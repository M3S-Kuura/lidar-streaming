import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
SRC_PATH = PROJECT_ROOT / "src"

sys.path.insert(0, str(SRC_PATH))

from src.cli import create_parser
from src.sender import Sender
from src.receiver import Receiver


def main():
    parser = create_parser()
    args = parser.parse_args()

    if args.mode == "sender":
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
    elif args.mode == "receiver":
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


if __name__ == "__main__":
    main()
