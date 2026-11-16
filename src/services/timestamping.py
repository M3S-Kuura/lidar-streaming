import socket
import threading
import struct
import logging

logger = logging.getLogger(__name__)


class TimestampReceiver:
    def __init__(self, port) -> None:
        self._timestamps = {}

        self._socket = socket.socket(
            socket.AF_INET,
            socket.SOCK_DGRAM,
        )
        self._socket.bind(("", port))

        self._running = True
        self._thread = threading.Thread(
            target=self._receiver_worker,
            daemon=True,
        )
        self._thread.start()

    def _receiver_worker(self):

        while self._running:
            try:
                data, _ = self._socket.recvfrom(12)
            except OSError:
                break

            sequence, timestamp = struct.unpack("!IQ", data)

            self._timestamps[sequence] = timestamp

    def get_time(self, key):
        return self._timestamps.pop(key, None)

    def close(self):
        self._running = False
        self._socket.close()
        self._thread.join(timeout=5)


class TimestampSender:
    def __init__(self, address, port) -> None:
        self._destination = (address, port)

        self._socket = socket.socket(
            socket.AF_INET,
            socket.SOCK_DGRAM,
        )

    def send(self, key, timestamp):
        packet = struct.pack("!IQ", key, timestamp)

        self._socket.sendto(
            packet,
            self._destination,
        )

    def close(self):
        self._socket.close()
