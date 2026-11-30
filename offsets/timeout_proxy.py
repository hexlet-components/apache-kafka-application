"""One broker proxy. Drop exactly the first Produce response after forwarding it."""

import os
import socket
import struct
import threading

lock = threading.Lock()
dropped = False


def read_exact(connection: socket.socket, length: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < length:
        part = connection.recv(length - len(chunks))
        if not part:
            raise EOFError
        chunks.extend(part)
    return bytes(chunks)


def frame(connection: socket.socket) -> tuple[bytes, bytes]:
    header = read_exact(connection, 4)
    size = struct.unpack(">i", header)[0]
    if size < 4 or size > 100_000_000:
        raise ValueError("invalid Kafka frame size")
    return header, read_exact(connection, size)


def handle(client: socket.socket) -> None:
    global dropped
    backend = socket.create_connection(
        (
            os.environ.get("BACKEND_HOST", "127.0.0.1"),
            int(os.environ.get("BACKEND_PORT", "29092")),
        )
    )
    requests: dict[int, int] = {}

    def requests_loop() -> None:
        try:
            while True:
                header, payload = frame(client)
                api_key, _, correlation = struct.unpack(">hhi", payload[:8])
                requests[correlation] = api_key
                backend.sendall(header + payload)
        except (EOFError, OSError, ValueError):
            backend.close()
            client.close()

    threading.Thread(target=requests_loop, daemon=True).start()
    try:
        while True:
            header, payload = frame(backend)
            correlation = struct.unpack(">i", payload[:4])[0]
            api_key = requests.pop(correlation, -1)
            with lock:
                drop = api_key == 0 and not dropped
                if drop:
                    dropped = True
            if drop:
                print("dropped Produce response after broker reply", flush=True)
            else:
                client.sendall(header + payload)
    except (EOFError, OSError, ValueError):
        backend.close()
        client.close()


with socket.create_server(
    (os.environ.get("LISTEN_HOST", "127.0.0.1"), 29093)
) as server:
    print("proxy ready :29093", flush=True)
    while True:
        connection, _ = server.accept()
        threading.Thread(target=handle, args=(connection,), daemon=True).start()
