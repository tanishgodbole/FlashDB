#!/usr/bin/env python3
"""Exercise concurrent clients, per-connection ordering, and shared writes."""

import socket
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor


def reserve_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def read_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        part = sock.recv(size - len(data))
        if not part:
            raise AssertionError("server closed before completing RESP value")
        data.extend(part)
    return bytes(data)


def read_line(sock):
    line = bytearray()
    while not line.endswith(b"\r\n"):
        line.extend(read_exact(sock, 1))
    return bytes(line[:-2])


def read_resp(sock):
    kind = read_exact(sock, 1)
    if kind == b":":
        return int(read_line(sock))
    if kind == b"$":
        length = int(read_line(sock))
        if length == -1:
            return None
        value = read_exact(sock, length)
        assert read_exact(sock, 2) == b"\r\n"
        return value
    if kind in (b"+", b"-"):
        return read_line(sock)
    raise AssertionError(f"unexpected response type {kind!r}")


def encode(*args):
    wire = [f"*{len(args)}\r\n".encode()]
    for arg in args:
        value = arg if isinstance(arg, bytes) else str(arg).encode()
        wire.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    return b"".join(wire)


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: concurrency_integration.py /path/to/flashdb-server")
    port = reserve_port()
    data_directory = tempfile.TemporaryDirectory(prefix="flashdb-concurrency-data-")
    server = subprocess.Popen([sys.argv[1], str(port), "--data-dir", data_directory.name], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    client_sockets = []
    try:
        deadline = time.monotonic() + 5
        while True:
            if server.poll() is not None:
                raise AssertionError(f"server exited at startup: {server.stderr.read().decode()}")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.5) as sock:
                    sock.sendall(encode("SET", "shared-counter", "0"))
                    assert read_resp(sock) == b"OK"
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise AssertionError("server did not start listening")
                time.sleep(0.02)

        clients = 100
        increments_per_client = 50

        def exercise_client(client_id):
            with socket.create_connection(("127.0.0.1", port), timeout=15) as sock:
                client_sockets.append(sock)
                sock.settimeout(15)
                # One large pipeline per client stresses both dispatch ordering
                # and synchronization around a single shared integer key.
                sock.sendall(b"".join(encode("INCR", "shared-counter")
                                      for _ in range(increments_per_client)) + encode("GET", "shared-counter"))
                replies = [read_resp(sock) for _ in range(increments_per_client)]
                observed_value = read_resp(sock)
                assert all(isinstance(value, int) for value in replies)
                assert replies == sorted(replies), f"client {client_id} saw replies out of order"
                assert isinstance(observed_value, bytes)
                return replies

        with ThreadPoolExecutor(max_workers=clients) as executor:
            results = list(executor.map(exercise_client, range(clients)))

        increments = [value for result in results for value in result]
        expected = list(range(1, clients * increments_per_client + 1))
        assert sorted(increments) == expected, "concurrent INCR lost or duplicated an update"

        with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
            sock.sendall(encode("GET", "shared-counter"))
            assert read_resp(sock) == str(clients * increments_per_client).encode()
        print("PASS: 100 concurrent clients, 5,000 atomic increments, ordered pipelines")
    finally:
        for sock in client_sockets:
            try:
                sock.close()
            except OSError:
                pass
        if server.poll() is None:
            server.send_signal(2)
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
        if server.returncode not in (0, None):
            raise AssertionError(f"server exit code {server.returncode}: {server.stderr.read().decode()}")
        data_directory.cleanup()


if __name__ == "__main__":
    main()
