import argparse
import logging

from services.timestamping import TimestampSender
from services.clock_sync import ClockSyncServer, now_ns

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


def build_transport(protocol, host, port, srt_latency_ms):
    """Returns the list of elements between udpsrc and the network."""
    if protocol == "udp":
        return [make_element("udpsink", "sink", host=host, port=port, sync=False)]

    if protocol == "rtp":
        return [
            make_element("rtpgstpay", "pay", mtu=1400, config_interval=1),
            make_element("udpsink", "sink", host=host, port=port, sync=False),
        ]

    if protocol == "srt":
        return [
            make_element(
                "srtsink",
                "sink",
                uri=f"srt://{host}:{port}?mode=caller&latency={srt_latency_ms}",
            )
        ]
    if protocol == "quic":
        return [
            make_element(
                "quinnquicsink",
                "sink",
                address=host,
                port=port,
                secure_connection=0,
            ),
        ]

    raise ValueError(f"Unknown protocol: {protocol}")


class Sender:

    def __init__(
        self,
        endpoint,
        benchmark,
        receiver_address,
        data_port,
        timestamp_port,
        sync_port,
        protocol="udp",
        srt_latency_ms=120,
        log_probe=None,
    ):
        self.benchmark = benchmark
        self.multisense = None
        self.pipeline = None
        self.protocol = protocol

        Gst.init(None)

        if not endpoint:
            endpoint = 2368
        else:
            endpoint = int(endpoint)

        self.pipeline = Gst.Pipeline.new("lidar-sender-pipeline")

        # This can be changed for example to an appsrc for better packet handling.
        src = make_element("udpsrc", "src", port=endpoint)
        if protocol != "udp":
            src.set_property("caps", Gst.Caps.from_string("application/octet-stream"))

        elements = [src] + build_transport(
            protocol, receiver_address, data_port, srt_latency_ms
        )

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
            self.clock_sync_server = ClockSyncServer(sync_port)

            self.timestamp_sender = TimestampSender(
                receiver_address,
                timestamp_port,
            )

            pad = self.pipeline.get_by_name("src").get_static_pad("src")

            if pad is None:
                raise RuntimeError("Couldn't get src pad of src element.")

            pad.add_probe(
                Gst.PadProbeType.BUFFER,
                self.source_probe,
            )

    def log_probe(self, pad, info):
        buffer = info.get_buffer()

        if buffer is None:
            return Gst.PadProbeReturn.OK

        print(buffer)

        return Gst.PadProbeReturn.OK

    def source_probe(self, pad, info):
        buffer = info.get_buffer()

        if buffer is None:
            return Gst.PadProbeReturn.OK

        success, map_info = buffer.map(Gst.MapFlags.READ)

        if not success:
            return Gst.PadProbeReturn.OK

        try:
            data = map_info.data

            sequence_offset = 831

            hesai_sequence = int.from_bytes(
                data[sequence_offset : sequence_offset + 4], byteorder="little"
            )

            timestamp_send = now_ns()
            self.timestamp_sender.send(
                key=hesai_sequence,
                timestamp=timestamp_send,
            )

        finally:
            buffer.unmap(map_info)

        return Gst.PadProbeReturn.OK

    def run(self):
        if self.pipeline is None:
            raise RuntimeError("Pipeline not defined can't start sender")

        logger.info("Set Gst pipeline state to PLAYING")
        self.pipeline.set_state(Gst.State.PLAYING)

        loop = GLib.MainLoop()

        try:
            loop.run()

        except KeyboardInterrupt:
            logger.info("Received stop signal. Shutting down...")
            pass

        finally:
            self.pipeline.set_state(Gst.State.NULL)

            if self.benchmark:
                self.timestamp_sender.close()
                self.clock_sync_server.close()

            if self.multisense:
                self.multisense.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog="Sender",
        description="Handles stream pipeline sender (or source)",
    )
    parser.add_argument(
        "-b",
        "--benchmark",
        action="store_true",
        help="""
        Turns on the benchmarking which in the case of sender will turn on
        Timestampsender and ClockSyncServer. The receiver will sync in
        respect to the sender as timesource without affecting the real system clock.
        """,
    )
    parser.add_argument(
        "-a",
        "--receiver-address",
        default="127.0.0.1",
        help="""
        The IP address of the receiver. Will default to localhost if none
        is provided which is meant for testing the software.
        """,
    )
    parser.add_argument(
        "--data-port",
        type=int,
        default=5000,
        help="""
        The UDP port on the receiver side which will receive the data.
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
        "-e",
        "--device-endpoint",
        help="""
        Determines the endpoint of the source device. For example ip for
        Multisense, port number for Hesai and device file for flir (/dev/videoX).
        """,
    )
    parser.add_argument(
        "-p",
        "--protocol",
        choices=PROTOCOLS,
        default="udp",
        help="Transport protocol used between sender and receiver.",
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

    Sender(
        benchmark=args.benchmark,
        endpoint=args.device_endpoint,
        receiver_address=args.receiver_address,
        data_port=args.data_port,
        timestamp_port=args.timestamp_port,
        sync_port=args.sync_port,
        protocol=args.protocol,
        srt_latency_ms=args.srt_latency,
        log_probe=args.log_probe,
    ).run()
