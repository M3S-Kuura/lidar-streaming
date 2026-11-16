from queue import Queue, Empty
from datetime import datetime
import os
import threading
import csv
import logging

logger = logging.getLogger(__name__)

POLL_INTERVAL_S = 0.05
GRACE_NS = 2_000_000_000  # wait this long for a late send timestamp
LATE_TTL_NS = 30_000_000_000  # keep timed-out entries this long in case they show up


class CSVWriter:
    def __init__(self, output, timestamp_receiver, clock_sync_client, now_ns) -> None:
        self._results = Queue()
        self.output = output
        self._rx = timestamp_receiver
        self._clock = clock_sync_client
        self._now_ns = now_ns  # same clock you use for timestamp_receive in the probe

        os.makedirs(output, exist_ok=True)

        logger.info("Starting CSV writer thread")
        self._thread = threading.Thread(target=self._writer_worker, daemon=True)
        self._thread.start()

    def _try_resolve(self, writer, seq, recv, status) -> bool:
        send = self._rx.get_time(seq)
        if send is None:
            return False
        send_local = self._clock.to_local_time(send)
        writer.writerow((send_local, recv, recv - send_local, seq, status))
        return True

    def _writer_worker(self):
        logger.info("Opening benchmark file")
        filename = f"benchmark_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
        path = os.path.join(self.output, filename)

        with open(path, "w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(
                [
                    "Send time (ns)",
                    "Receive time (ns)",
                    "Latency (ns)",
                    "Sequence",
                    "Status",
                ]
            )

            pending = {}  # seq -> receive time, still waiting for send timestamp
            expired = {}  # seq -> (receive time, expired_at), written without send ts
            rows = 0
            last_flushed = 0
            closing = False

            logger.info("Starting CSV writer loop")
            while True:
                # 1. drain the queue (block briefly so we still poll pending)
                try:
                    item = self._results.get(timeout=POLL_INTERVAL_S)
                    while True:
                        if item is None:
                            closing = True
                            break
                        recv, seq = item
                        pending[seq] = recv
                        item = (
                            self._results.get_nowait()
                        )  # This will raise Empty exception when the queue is empty
                except Empty:
                    pass

                now = self._now_ns()

                # 2. resolve pending entries independently of each other
                for seq, recv in list(pending.items()):
                    if self._try_resolve(writer, seq, recv, "ok"):
                        del pending[seq]
                        rows += 1
                    elif closing or now - recv > GRACE_NS:
                        writer.writerow(("", recv, "", seq, "no_send_ts"))
                        expired[seq] = (recv, now)
                        del pending[seq]
                        rows += 1

                # 3. very late arrivals: append a complete row flagged "late"
                for seq, (recv, expired_at) in list(expired.items()):
                    if self._try_resolve(writer, seq, recv, "late"):
                        del expired[seq]
                        rows += 1
                    elif closing or now - expired_at > LATE_TTL_NS:
                        del expired[seq]

                if rows - last_flushed >= 100:
                    file.flush()
                    last_flushed = rows

                if closing:
                    break

            logger.info("CSV writer loop closed, wrote %d rows", rows)

        logger.info("Benchmark file closed")

    def submit(self, receive_time, sequence) -> None:
        self._results.put((receive_time, sequence))

    def close(self):
        self._results.put(None)
        self._thread.join()
        logger.info("Closed CSV writer thread")
