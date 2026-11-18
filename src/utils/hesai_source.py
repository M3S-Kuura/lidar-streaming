import socket
from queue import Queue


class HesaiSource:
    def __init__(self, port, **kwargs):
        self._queue = Queue()
        try:
            if not callable(kwargs["callback"]):
                raise RuntimeError("Only callable functions allowed in callback!")
            self._on_packet = kwargs["callback"]

            self._socket = socket.socket(
                socket.AF_INET,
                socket.SOCK_DGRAM,
            )
            self._socket.bind(("", port))
        except Exception as e:
            print("Something went wrong while initializing HesaiSource.")
            print(e)

    def start(self):
        while True:
            try:
                data, _ = self._socket.recvfrom(861)
            except OSError:
                break

            if self._on_packet is not None:
                self._queue.put(data)
                self._on_packet(data)

    def close(self):
        self._socket.close()


def main():
    callback = lambda d: print(f"Received {len(d)} bytes of data")
    source = HesaiSource(port=2369, callback=callback)

    try:
        source.start()
    except KeyboardInterrupt:
        pass
    finally:
        source.close()


if __name__ == "__main__":
    main()
