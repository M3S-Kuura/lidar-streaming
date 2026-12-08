import argparse

PROTOCOLS = ("udp", "rtp", "srt", "quic")

DEFAULT_DATA_PORT = 5000
DEFAULT_TIMESTAMP_PORT = 6000
DEFAULT_SYNC_PORT = 7000
DEFAULT_SRT_LATENCY = 120
DEFAULT_ADDRESS = "127.0.0.1"


def create_parser(mode=None) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="Streamer",
        description="Handles sender and receiver.",
    )

    if not mode:
        subparsers = parser.add_subparsers(
            required=True,
            dest="mode",
        )

        sender = subparsers.add_parser("sender")
        _add_common_arguments(sender)
        _add_sender_arguments(sender)

        receiver = subparsers.add_parser("receiver")
        _add_common_arguments(receiver)
        _add_receiver_arguments(receiver)
    elif mode == "sender":
        _add_common_arguments(parser)
        _add_sender_arguments(parser)
    elif mode == "receiver":
        _add_common_arguments(parser)
        _add_receiver_arguments(parser)
    else:
        raise RuntimeError("Unsupported streamer mode!")

    return parser


def _add_common_arguments(parser: argparse.ArgumentParser) -> None:
    """Add arguments shared by sender and receiver."""

    parser.add_argument(
        "-b",
        "--benchmark",
        action="store_true",
        help="Enable benchmarking and clock synchronization.",
    )
    parser.add_argument(
        "--data-port",
        type=int,
        default=DEFAULT_DATA_PORT,
        help=f"Data port. Defaults to {DEFAULT_DATA_PORT}.",
    )
    parser.add_argument(
        "--timestamp-port",
        type=int,
        default=DEFAULT_TIMESTAMP_PORT,
        help=f"Timestamp UDP port. Defaults to {DEFAULT_TIMESTAMP_PORT}.",
    )
    parser.add_argument(
        "--sync-port",
        type=int,
        default=DEFAULT_SYNC_PORT,
        help=f"Clock synchronization UDP port. Defaults to {DEFAULT_SYNC_PORT}.",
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
        default=DEFAULT_SRT_LATENCY,
        metavar="MS",
        help=(
            "SRT latency window in milliseconds. " f"Defaults to {DEFAULT_SRT_LATENCY}."
        ),
    )
    parser.add_argument(
        "--log-probe",
        nargs=2,
        metavar=("ELEMENT", "PAD"),
        help="Attach a logging probe to ELEMENT and PAD.",
    )


def _add_sender_arguments(parser: argparse.ArgumentParser) -> None:
    """Add sender-specific arguments."""

    parser.add_argument(
        "-a",
        "--receiver-address",
        default=DEFAULT_ADDRESS,
        metavar="ADDRESS",
        help=f"Receiver IP address. Defaults to {DEFAULT_ADDRESS}.",
    )
    parser.add_argument(
        "-e",
        "--device-endpoint",
        metavar="ENDPOINT",
        help=(
            "Source device endpoint, e.g. an IP address for Multisense, "
            "a port for Hesai, or /dev/videoX for FLIR."
        ),
    )


def _add_receiver_arguments(parser: argparse.ArgumentParser) -> None:
    """Add receiver-specific arguments."""

    parser.add_argument(
        "-o",
        "--output",
        default="benchmarks",
        metavar="PATH",
        help="Benchmark output path. Defaults to 'benchmarks'.",
    )
    parser.add_argument(
        "-s",
        "--sender-address",
        default=DEFAULT_ADDRESS,
        metavar="ADDRESS",
        help=f"Sender IP address. Defaults to {DEFAULT_ADDRESS}.",
    )
    parser.add_argument(
        "-r",
        "--route-address",
        default=DEFAULT_ADDRESS,
        metavar="ADDRESS",
        help=f"Address to which the stream is routed. Defaults to {DEFAULT_ADDRESS}.",
    )


if __name__ == "__main__":
    parser = create_parser()
    args = parser.parse_args()
    print(args)
