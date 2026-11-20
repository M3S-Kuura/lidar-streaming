import argparse
import logging

from services.csv_writer import CSVWriter
from services.timestamping import TimestampReceiver
from services.clock_sync import ClockSyncClient, now_ns

import gi

gi.require_version("Gst", "1.0")
gi.require_version("GLib", "2.0")
gi.require_version("GstRtp", "1.0")

from gi.repository import Gst, GLib, GstRtp

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s][%(name)s] %(message)s",
    datefmt="%Y/%m/%d %H:%M:%S",
)

PROTOCOLS = ("udp", "rtp", "srt", "quic")

RTP_CAPS = (
    "application/x-rtp, media=(string)application, clock-rate=(int)90000, "
    "encoding-name=(string)X-GST, payload=(int)96"
)


def make_element(factory, name, **props):
    element = Gst.ElementFactory.make(factory, name)
    if not element:
        raise RuntimeError(
            f"Could not create '{factory}' element. Is the GStreamer plugin installed?"
        )
    for key, value in props.items():
        key = str(key).replace("_", "-")
        element.set_property(key, value)
    return element


def build_source(protocol, port, srt_latency_ms):
    """Returns the list of elements from the network up to the raw Hesai packets."""
    if protocol == "udp":
        return [make_element("udpsrc", "src", port=port)]

    if protocol == "rtp":
        return [
            make_element(
                "udpsrc", "src", port=port, caps=Gst.Caps.from_string(RTP_CAPS)
            ),
            make_element("rtpgstdepay", "depay"),
        ]

    if protocol == "srt":
        return [
            make_element(
                "srtsrc",
                "src",
                uri=f"srt://0.0.0.0:{port}?mode=listener&latency={srt_latency_ms}",
                keep_listening=True,
            )
        ]

    if protocol == "quic":
        return [
            make_element(
                "quinnquicsrc",
                "src",
                address="0.0.0.0",
                port=port,
                secure_connection=False,
            ),
        ]

    raise ValueError(f"Unknown protocol: {protocol}")


class Receiver:

    def __init__(
        self,
        benchmark,
        output,
        sender_address,
        route_address,
        data_port,
        timestamp_port,
        sync_port,
        protocol="udp",
        srt_latency_ms=120,
        log_probe=None,
    ):

        self.benchmark = benchmark
        self.output = output
        self.sender_address = sender_address
        self.sync_port = sync_port
        self.protocol = protocol
        self.pending_latencies = {}

        self.timestamp_receiver = None
        self.clock_sync_client = None
        self.writer = None

        self.pipeline = Gst.Pipeline.new("lidar-receiver-pipeline")

        # sync=False so the sink never waits on timestamps that come from the
        # sender's pipeline clock (GDP and RTP carry them across)
        sink = make_element(
            "udpsink", "sink", host=route_address, port=2368, sync=False
        )

        elements = build_source(protocol, data_port, srt_latency_ms) + [sink]

        for element in elements:
            self.pipeline.add(element)

        for upstream, downstream in zip(elements, elements[1:]):
            if not upstream.link(downstream):
                raise RuntimeError(
                    f"Could not link {upstream.get_name()} to {downstream.get_name()}."
                )

        logger.info("Using protocol: %s", protocol)

        if log_probe:
            pad = self.pipeline.get_by_name(log_probe[0]).get_static_pad(log_probe[1])

            if pad is None:
                raise RuntimeError(
                    f"Couldn't get {log_probe[1]} pad of {log_probe[0]} element."
                )

            pad.add_probe(
                Gst.PadProbeType.BUFFER,
                self.log_probe,
            )

        if benchmark:
            self.timestamp_receiver = TimestampReceiver(timestamp_port)

            pad = sink.get_static_pad("sink")

            if pad is None:
                raise RuntimeError("Couldn't get the sink pad of sink element.")

            pad.add_probe(
                Gst.PadProbeType.BUFFER,
                self.sink_probe,
            )

    def start_benchmark(self):
        self.clock_sync_client = ClockSyncClient(self.sender_address, self.sync_port)
        self.clock_sync_client.wait_until_synced()

        self.writer = CSVWriter(
            output=self.output,
            timestamp_receiver=self.timestamp_receiver,
            clock_sync_client=self.clock_sync_client,
            now_ns=now_ns,
        )

    def log_probe(self, pad, info):
        buffer = info.get_buffer()

        if buffer is None:
            return Gst.PadProbeReturn.OK

        print(buffer)

        return Gst.PadProbeReturn.OK

    def sink_probe(self, pad, info):
        timestamp_receive = now_ns()

        # Clock sync is still running, nothing to record into yet
        if self.writer is None:
            return Gst.PadProbeReturn.OK

        buffer = info.get_buffer()

        if buffer is None:
            return Gst.PadProbeReturn.OK

        success, map_info = buffer.map(Gst.MapFlags.READ)

        if not success:
            return Gst.PadProbeReturn.OK

        try:
            data = map_info.data

            sequence_offset = 831

            if len(data) < sequence_offset + 4:
                return Gst.PadProbeReturn.OK

            hesai_sequence = int.from_bytes(
                data[sequence_offset : sequence_offset + 4], byteorder="little"
            )

            self.writer.submit(timestamp_receive, hesai_sequence)

        finally:
            buffer.unmap(map_info)

        return Gst.PadProbeReturn.OK

    def run(self):

        logger.info("Set Gst pipeline state to PLAYING")

        self.pipeline.set_state(Gst.State.PLAYING)

        loop = GLib.MainLoop()

        try:
            if self.benchmark:
                self.start_benchmark()

            loop.run()

        except KeyboardInterrupt:
            logger.info("Received stop signal. Shutting down...")

        finally:
            self.pipeline.set_state(Gst.State.NULL)

            if self.benchmark:
                if self.timestamp_receiver:
                    self.timestamp_receiver.close()
                if self.clock_sync_client:
                    self.clock_sync_client.close()
                if self.writer:
                    self.writer.close()


if __name__ == "__main__":
    Gst.init(None)

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "-b",
        "--benchmark",
        action="store_true",
        help="""
        Turns on the benchmarking which in the case of receiver will turn on
        CSVWriter, TimestampReceiver and ClockSyncClient. The receiver will sync in
        respect to the sender as timesource without affecting the real system clock.
        The CSVWriter will be responsible for recording the benchmark results.
        """,
    )
    parser.add_argument(
        "-o",
        "--output",
        default="benchmarks",
    )
    parser.add_argument(
        "-s",
        "--sender-address",
        default="127.0.0.1",
        help="""
        The IP address of the sender. Will default to localhost if none
        is provided which is meant for testing the software.
        """,
    )
    parser.add_argument(
        "-r",
        "--route-address",
        default="127.0.0.1",
        help="""
        The IP address where the stream is routed. Will default to localhost if none
        is provided which is meant for testing.
        """,
    )
    parser.add_argument(
        "--data-port",
        type=int,
        default=5000,
        help="""
        The port on the receiver side which will receive the data.
        Can be changed if needed for example if the port is reserved
        but defaults to 5000.
        """,
    )
    parser.add_argument(
        "--timestamp-port",
        type=int,
        default=6000,
        help="""
        The UDP port on the receiver which will listen for incoming
        timestamps. UDP because we want the transport to be fast and
        if some of the packets get lost it is not a problem since for
        statistical testing that won't matter.
        """,
    )
    parser.add_argument(
        "--sync-port",
        type=int,
        default=7000,
        help="""
        The UDP port on the sender which will be used by the receiver
        to get the offset of the clocks between the two sides of the pipeline
        in an NTP style of exchange.
        """,
    )
    parser.add_argument(
        "-p",
        "--protocol",
        choices=PROTOCOLS,
        default="udp",
        help="Transport protocol used between sender and receiver. Must match the sender.",
    )
    parser.add_argument(
        "--srt-latency",
        type=int,
        default=120,
        help="SRT latency window in ms (only used with --protocol srt).",
    )
    parser.add_argument(
        "--log-probe",
        type=str,
        nargs=2,
        default=None,
        metavar=("ELEMENT", "PAD"),
    )
    args = parser.parse_args()

    Receiver(
        benchmark=args.benchmark,
        output=args.output,
        sender_address=args.sender_address,
        route_address=args.route_address,
        data_port=args.data_port,
        timestamp_port=args.timestamp_port,
        sync_port=args.sync_port,
        protocol=args.protocol,
        srt_latency_ms=args.srt_latency,
        log_probe=args.log_probe,
    ).run()
