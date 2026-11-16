"""
Software clock synchronization between a sender and a receiver on
different machines.

Each machine timestamps with its own monotonic clock (``now_ns``). Those
clocks have unrelated epochs and slightly different rates, so a raw
difference of two timestamps from different machines is meaningless.
This module estimates the *affine* relation between the two clocks,

    sender_time = receiver_time + offset + drift * (receiver_time - ref)

using an NTP-style four-timestamp exchange over UDP, and exposes helpers
to translate timestamps in either direction.

Protocol (big-endian, timestamps in ns):

    request: ! B Q       -> (SYNC_REQUEST, seq)
    reply:   ! B Q q q   -> (SYNC_REPLY, seq, t2, t3)

    t1 = client send time      (receiver clock, kept locally)
    t2 = server receive time   (sender clock)
    t3 = server send time      (sender clock)
    t4 = client receive time   (receiver clock, kept locally)

    delay  = (t4 - t1) - (t3 - t2)
    offset = ((t2 - t1) + (t3 - t4)) / 2        # sender - receiver

Estimation pipeline on the client:

  1. Each *round* sends several probes and keeps the min-delay one
     (least queueing, hence least asymmetry error).
  2. The last ``window`` rounds are kept. Rounds whose delay is far above
     the window minimum are discarded.
  3. A Theil-Sen (median-of-slopes) line is fitted to offset vs. time, so
     both offset and drift are tracked and single outliers are ignored.
     Until enough history exists, the newest good round is used with
     zero drift.
  4. If a new round disagrees with the model by far more than its own
     uncertainty (server restart, suspend/resume, clock step), history is
     discarded and the estimate is rebuilt.

Both sides must stamp their application data with ``clocksync.now_ns``
(or an equivalent clock) for the translation to be meaningful.

Accuracy notes:
  * Error is bounded by roughly ``rtt / 2`` if the path is asymmetric; the
    bound is exposed as ``error_bound_ns``. Symmetric paths do far better.
  * User-space Python timestamping adds tens of microseconds of noise.
    Min-delay filtering absorbs most of it, but it sets a floor. For
    better, use SO_TIMESTAMPING or move the sync path to C/Rust.
  * Run the server in its own process if the sender's hot loop holds the
    GIL for long stretches; GIL stalls land directly in t2/t3.

CLI:
    python clocksync.py server --port 9999
    python clocksync.py client --host 10.0.0.2 --port 9999
    python clocksync.py selftest
"""

from __future__ import annotations

import logging
import socket
import struct
import threading
import time
from collections import deque
from dataclasses import dataclass
from statistics import median
from typing import Callable, Deque, Optional, Tuple

log = logging.getLogger(__name__)

SYNC_REQUEST = 1
SYNC_REPLY = 2

REQUEST_FORMAT = "!BQ"
REQUEST_SIZE = struct.calcsize(REQUEST_FORMAT)

REPLY_FORMAT = "!BQqq"
REPLY_SIZE = struct.calcsize(REPLY_FORMAT)

_RECV_BUFSIZE = (
    64  # larger than any valid packet; oversized ones are rejected by length
)

# --------------------------------------------------------------------------
# Clock
# --------------------------------------------------------------------------

if hasattr(time, "CLOCK_MONOTONIC_RAW"):
    _CLOCK_ID = time.CLOCK_MONOTONIC_RAW

    def now_ns() -> int:
        """Monotonic, NTP-slew-free clock (Linux CLOCK_MONOTONIC_RAW)."""
        return time.clock_gettime_ns(_CLOCK_ID)

else:  # macOS / Windows: best available

    def now_ns() -> int:
        return time.monotonic_ns()


Clock = Callable[[], int]


class NotSyncedError(RuntimeError):
    """Raised when a conversion is requested before the first sync."""


# --------------------------------------------------------------------------
# Estimate (immutable snapshot)
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class SyncEstimate:
    """
    Immutable model of  sender = receiver + offset + slope * (receiver - ref).

    Being immutable, it can be read from any thread without locking.
    """

    ref_ns: int  # receiver-clock time the model is anchored at
    offset_ns: int  # (sender - receiver) at ref_ns
    slope: float  # d(offset)/d(time), dimensionless (1e-6 == 1 ppm)
    rtt_ns: int  # smallest round-trip delay among rounds used
    error_bound_ns: int  # worst-case offset error from path asymmetry (rtt/2)
    residual_ns: int  # median |fit residual|: empirical measurement noise
    rounds_used: int
    updated_at_ns: int  # receiver-clock time of the most recent round

    @property
    def drift_ppm(self) -> float:
        return self.slope * 1e6

    def offset_at(self, local_ns: int) -> int:
        """Offset (sender - receiver) at a given receiver-clock time."""
        return self.offset_ns + round(self.slope * (local_ns - self.ref_ns))

    def to_local(self, remote_ns: int) -> int:
        """Sender-clock timestamp -> receiver-clock timestamp."""
        # remote = t + offset + slope * (t - ref)  =>  solve for t.
        d = remote_ns - self.ref_ns - self.offset_ns
        return self.ref_ns + d - round(d * self.slope / (1.0 + self.slope))

    def to_remote(self, local_ns: int) -> int:
        """Receiver-clock timestamp -> sender-clock timestamp."""
        return local_ns + self.offset_at(local_ns)


# --------------------------------------------------------------------------
# Server (runs on the sender)
# --------------------------------------------------------------------------


class ClockSyncServer:
    """Answers sync requests with receive/send timestamps."""

    def __init__(self, port: int, host: str = "", clock: Clock = now_ns):
        self._clock = clock
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind((host, port))
        self._sock.settimeout(0.25)  # lets the loop notice shutdown
        self.port = self._sock.getsockname()[1]

        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._serve, name="clocksync-server", daemon=True
        )
        self._thread.start()

    def _serve(self) -> None:
        clock = self._clock
        sock = self._sock
        buf = bytearray(_RECV_BUFSIZE)
        reply = bytearray(REPLY_SIZE)
        pack_reply = struct.Struct(REPLY_FORMAT).pack_into
        unpack_req = struct.Struct(REQUEST_FORMAT).unpack_from

        while not self._stop.is_set():
            try:
                n, addr = sock.recvfrom_into(buf)
            except socket.timeout:
                continue
            except OSError:
                break
            t2 = clock()  # immediately after the receive syscall

            if n != REQUEST_SIZE:
                continue
            msg_type, seq = unpack_req(buf)
            if msg_type != SYNC_REQUEST:
                continue

            # clock() is evaluated last among the arguments, so t3 is taken
            # just before packing and sending.
            pack_reply(reply, 0, SYNC_REPLY, seq, t2, clock())
            try:
                sock.sendto(reply, addr)
            except OSError:
                continue  # transient (e.g. ENOBUFS); the client will retry

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2.0)
        self._sock.close()

    def __enter__(self) -> "ClockSyncServer":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


# --------------------------------------------------------------------------
# Client (runs on the receiver)
# --------------------------------------------------------------------------

_Sample = Tuple[int, int, int]  # (local midpoint time, offset, delay)


class ClockSyncClient:
    """
    Continuously estimates the sender/receiver clock relation.

    Parameters
    ----------
    interval:          seconds between rounds once warmed up
    warmup_interval:   seconds between rounds until ``min_fit_rounds`` exist
    samples_per_round: probes per round (the min-delay one is kept)
    sample_spacing:    seconds between probes within a round
    timeout:           per-probe reply deadline, seconds
    window:            number of rounds kept for the fit
    min_fit_rounds:    rounds required before a drift fit is attempted
    min_fit_span:      seconds of history required before a drift fit
    max_drift_ppm:     fitted drift beyond this is distrusted (set to 0)
    delay_slack:       rounds with delay > 2*min_delay + slack are dropped (s)
    step_threshold:    disagreement (s) beyond which history is reset
    clock:             must match what the application uses for timestamps
    """

    def __init__(
        self,
        host: str,
        port: int,
        interval: float = 1.0,
        warmup_interval: float = 0.25,
        samples_per_round: int = 8,
        sample_spacing: float = 0.01,
        timeout: float = 0.2,
        window: int = 30,
        min_fit_rounds: int = 6,
        min_fit_span: float = 8.0,
        max_drift_ppm: float = 200.0,
        delay_slack: float = 50e-6,
        step_threshold: float = 5e-3,
        clock: Clock = now_ns,
    ):
        self._clock = clock
        self._interval = interval
        self._warmup_interval = warmup_interval
        self._samples_per_round = samples_per_round
        self._sample_spacing = sample_spacing
        self._timeout = timeout
        self._min_fit_rounds = min_fit_rounds
        self._min_fit_span_ns = int(min_fit_span * 1e9)
        self._max_slope = max_drift_ppm * 1e-6
        self._delay_slack_ns = int(delay_slack * 1e9)
        self._step_threshold_ns = int(step_threshold * 1e9)

        self._history: Deque[_Sample] = deque(maxlen=window)
        self._estimate: Optional[SyncEstimate] = None
        self._synced = threading.Event()
        self._seq = 0

        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # connect() filters out datagrams from other sources and surfaces
        # ICMP "port unreachable" as ConnectionRefusedError.
        self._sock.connect((host, port))

        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name="clocksync-client", daemon=True
        )
        self._thread.start()

    # -- probing -----------------------------------------------------------

    def _probe_once(self) -> Optional[_Sample]:
        self._seq += 1
        seq = self._seq
        request = struct.pack(REQUEST_FORMAT, SYNC_REQUEST, seq)
        clock = self._clock
        sock = self._sock
        deadline = time.monotonic() + self._timeout

        try:
            t1 = clock()  # as close to the send syscall as possible
            sock.send(request)
        except OSError:
            return None

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            sock.settimeout(remaining)
            try:
                data = sock.recv(_RECV_BUFSIZE)
            except OSError:  # timeout, connection refused, closed
                return None
            t4 = clock()  # immediately after the receive syscall

            if len(data) != REPLY_SIZE:
                continue
            msg_type, rseq, t2, t3 = struct.unpack(REPLY_FORMAT, data)
            if msg_type != SYNC_REPLY or rseq != seq:
                continue  # stale reply from an earlier probe: keep reading

            delay = (t4 - t1) - (t3 - t2)
            if delay < 0:
                return None  # impossible; clock misbehaviour or corrupt data
            offset = ((t2 - t1) + (t3 - t4)) // 2
            return (t1 + t4) // 2, offset, delay

    def _run_round(self) -> Optional[_Sample]:
        best: Optional[_Sample] = None
        for i in range(self._samples_per_round):
            if self._stop.is_set():
                return None
            sample = self._probe_once()
            if sample is not None and (best is None or sample[2] < best[2]):
                best = sample
            if i < self._samples_per_round - 1:
                self._stop.wait(self._sample_spacing)
        return best

    def _run(self) -> None:
        while not self._stop.is_set():
            sample = self._run_round()
            if sample is not None:
                self._ingest(sample)
            warming = len(self._history) < self._min_fit_rounds
            self._stop.wait(self._warmup_interval if warming else self._interval)

    # -- estimation --------------------------------------------------------

    def _ingest(self, sample: _Sample) -> None:
        t, offset, delay = sample
        est = self._estimate
        if est is not None:
            deviation = offset - est.offset_at(t)
            tolerance = self._step_threshold_ns + delay // 2 + est.error_bound_ns
            if abs(deviation) > tolerance:
                log.warning(
                    "clock step detected (%.3f ms off model); resetting sync history",
                    deviation / 1e6,
                )
                self._history.clear()

        self._history.append(sample)
        self._estimate = self._fit(list(self._history))
        self._synced.set()

    def _fit(self, history: list) -> SyncEstimate:
        min_delay = min(d for _, _, d in history)
        limit = 2 * min_delay + self._delay_slack_ns
        good = [s for s in history if s[2] <= limit]

        ref, ref_offset, _ = good[-1]
        xs = [t - ref for t, _, _ in good]
        ys = [o - ref_offset for _, o, _ in good]  # small ints: float-safe
        span = xs[-1] - xs[0]

        slope = 0.0
        if len(good) >= self._min_fit_rounds and span >= self._min_fit_span_ns:
            min_dx = span / 4  # pairs close in time are noise-dominated
            slopes = [
                (ys[j] - ys[i]) / (xs[j] - xs[i])
                for i in range(len(good))
                for j in range(i + 1, len(good))
                if xs[j] - xs[i] >= min_dx
            ]
            if slopes:
                slope = median(slopes)
                if abs(slope) > self._max_slope:
                    log.warning(
                        "fitted drift %.1f ppm implausible; ignoring", slope * 1e6
                    )
                    slope = 0.0

        if slope != 0.0:
            intercept = median(y - slope * x for x, y in zip(xs, ys))
            residual = int(
                median(abs(y - slope * x - intercept) for x, y in zip(xs, ys))
            )
            offset_at_ref = ref_offset + round(intercept)
        else:
            offset_at_ref = ref_offset
            residual = 0

        return SyncEstimate(
            ref_ns=ref,
            offset_ns=offset_at_ref,
            slope=slope,
            rtt_ns=min_delay,
            error_bound_ns=min_delay // 2,
            residual_ns=residual,
            rounds_used=len(good),
            updated_at_ns=history[-1][0],
        )

    # -- public API --------------------------------------------------------

    def wait_until_synced(self, timeout: float = 10.0) -> bool:
        return self._synced.wait(timeout)

    @property
    def estimate(self) -> SyncEstimate:
        est = self._estimate
        if est is None:
            raise NotSyncedError("no successful sync round yet")
        return est

    @property
    def is_synced(self) -> bool:
        return self._estimate is not None

    @property
    def offset_ns(self) -> int:
        """Current (sender - receiver) offset, extrapolated to now."""
        return self.estimate.offset_at(self._clock())

    @property
    def round_trip_delay_ns(self) -> int:
        return self.estimate.rtt_ns

    @property
    def error_bound_ns(self) -> int:
        return self.estimate.error_bound_ns

    def staleness_s(self) -> float:
        """Seconds since the last successful round."""
        return (self._clock() - self.estimate.updated_at_ns) / 1e9

    def to_local_time(self, remote_time_ns: int) -> int:
        """Sender-clock timestamp -> receiver-clock timestamp."""
        return self.estimate.to_local(remote_time_ns)

    def to_remote_time(self, local_time_ns: int) -> int:
        """Receiver-clock timestamp -> sender-clock timestamp."""
        return self.estimate.to_remote(local_time_ns)

    def one_way_latency_ns(
        self, sender_timestamp_ns: int, receive_timestamp_ns: int
    ) -> int:
        """
        Latency of a message stamped by the sender at ``sender_timestamp_ns``
        and received at ``receive_timestamp_ns`` (receiver clock).
        """
        return receive_timestamp_ns - self.to_local_time(sender_timestamp_ns)

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2.0)
        self._sock.close()

    def __enter__(self) -> "ClockSyncClient":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


# --------------------------------------------------------------------------
# CLI / self-test
# --------------------------------------------------------------------------


def _format(est: SyncEstimate) -> str:
    return (
        f"offset={est.offset_ns / 1e6:+.6f} ms  drift={est.drift_ppm:+.2f} ppm  "
        f"rtt={est.rtt_ns / 1e3:.1f} us  bound=+-{est.error_bound_ns / 1e3:.1f} us  "
        f"noise={est.residual_ns / 1e3:.1f} us  rounds={est.rounds_used}"
    )


def _selftest(duration: float, offset_s: float, drift_ppm: float) -> int:
    """Loopback test against a server clock with a known offset and drift."""
    base = now_ns()

    def skewed_clock() -> int:
        t = now_ns()
        return t + int(offset_s * 1e9) + int((t - base) * drift_ppm * 1e-6)

    def true_offset(local_ns: int) -> int:
        return int(offset_s * 1e9) + int((local_ns - base) * drift_ppm * 1e-6)

    with ClockSyncServer(
        0, host="127.0.0.1", clock=skewed_clock
    ) as server, ClockSyncClient(
        "127.0.0.1",
        server.port,
        interval=0.2,
        min_fit_span=2.0,
        max_drift_ppm=max(200.0, abs(drift_ppm) * 2),
    ) as client:
        if not client.wait_until_synced(5.0):
            print("FAIL: never synced")
            return 1
        end = time.monotonic() + duration
        while time.monotonic() < end:
            time.sleep(1.0)
            est = client.estimate
            now = now_ns()
            err = est.offset_at(now) - true_offset(now)
            print(f"{_format(est)}  err_now={err / 1e3:+.1f} us")

        est = client.estimate
        now = now_ns()
        err_us = abs(est.offset_at(now) - true_offset(now)) / 1e3
        # round-trip conversion sanity check
        probe = now_ns()
        rt_err = client.to_local_time(client.to_remote_time(probe)) - probe
        drift_err = abs(est.drift_ppm - drift_ppm)
        print(
            f"\nfinal offset error: {err_us:.1f} us, drift error: {drift_err:.2f} ppm, "
            f"round-trip conversion error: {rt_err} ns"
        )
        ok = err_us < 500 and drift_err < 5 and abs(rt_err) <= 1
        print("PASS" if ok else "FAIL")
        return 0 if ok else 1


def _main() -> int:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("server")
    s.add_argument("--port", type=int, default=9999)

    c = sub.add_parser("client")
    c.add_argument("--host", required=True)
    c.add_argument("--port", type=int, default=9999)

    t = sub.add_parser("selftest")
    t.add_argument("--duration", type=float, default=10.0)
    t.add_argument(
        "--offset", type=float, default=10.0, help="injected offset, seconds"
    )
    t.add_argument("--drift-ppm", type=float, default=50.0)

    args = ap.parse_args()

    if args.cmd == "selftest":
        return _selftest(args.duration, args.offset, args.drift_ppm)

    try:
        if args.cmd == "server":
            with ClockSyncServer(args.port):
                print(f"serving on UDP {args.port} (Ctrl-C to stop)")
                threading.Event().wait()
        else:
            with ClockSyncClient(args.host, args.port) as client:
                while True:
                    time.sleep(1.0)
                    if client.is_synced:
                        print(_format(client.estimate))
                    else:
                        print("waiting for server...")
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
