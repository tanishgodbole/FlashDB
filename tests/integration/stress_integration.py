#!/usr/bin/env python3
"""Concurrent persistent-connection and pipelined write stress test."""

import concurrent.futures
import socket
import subprocess
import sys
import tempfile
import time


CLIENTS = 100
INCREMENTS_PER_CLIENT = 200
PIPELINE_DEPTH = 25


def reserve_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def encode(*args):
    parts = [f"*{len(args)}\r\n".encode()]
    for arg in args:
        value = str(arg).encode()
        parts.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    return b"".join(parts)


def read_exact(sock, size):
    result = bytearray()
    while len(result) < size:
        part = sock.recv(size - len(result))
        if not part:
            raise AssertionError("connection closed during stress response")
        result.extend(part)
    return bytes(result)


def read_line(sock):
    result = bytearray()
    while not result.endswith(b"\r\n"):
        result.extend(read_exact(sock, 1))
    return bytes(result[:-2])


def read_integer(sock):
    if read_exact(sock, 1) != b":":
        raise AssertionError("expected integer response")
    return int(read_line(sock))


def increment_client(port, client_id):
    key = f"stress:{client_id}"
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        sock.settimeout(10)
        for start in range(0, INCREMENTS_PER_CLIENT, PIPELINE_DEPTH):
            count = min(PIPELINE_DEPTH, INCREMENTS_PER_CLIENT - start)
            sock.sendall(b"".join(encode("INCR", key) for _ in range(count)))
            for expected in range(start + 1, start + count + 1):
                actual = read_integer(sock)
                if actual != expected:
                    raise AssertionError(f"{key}: got {actual}, expected {expected}")
    return key


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: stress_integration.py /path/to/flashdb-server")
    port = reserve_port()
    with tempfile.TemporaryDirectory(prefix="flashdb-stress-") as data_dir:
        server = subprocess.Popen(
            [sys.argv[1], str(port), "--data-dir", data_dir, "--fsync", "no"],
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                if server.poll() is not None:
                    raise AssertionError(f"server exited during startup: {server.stderr.read().decode()}")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                        break
                except OSError:
                    time.sleep(0.02)
            else:
                raise AssertionError("server did not start listening")

            started = time.monotonic()
            with concurrent.futures.ThreadPoolExecutor(max_workers=CLIENTS) as executor:
                futures = [executor.submit(increment_client, port, client) for client in range(CLIENTS)]
                keys = [future.result(timeout=45) for future in futures]
            elapsed = time.monotonic() - started

            for key in keys:
                with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                    sock.settimeout(5)
                    sock.sendall(encode("GET", key))
                    if read_exact(sock, 1) != b"$":
                        raise AssertionError(f"{key}: expected bulk value")
                    length = int(read_line(sock))
                    value = read_exact(sock, length)
                    if read_exact(sock, 2) != b"\r\n" or value != str(INCREMENTS_PER_CLIENT).encode():
                        raise AssertionError(f"{key}: final count was {value!r}")

            operations = CLIENTS * INCREMENTS_PER_CLIENT
            print(f"PASS: {CLIENTS} clients, {operations} pipelined INCR operations; "
                  f"integrity verified, elapsed={elapsed:.3f}s, throughput={operations / elapsed:.0f} ops/s")
        finally:
            if server.poll() is None:
                server.send_signal(2)
                try:
                    server.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()
            if server.returncode not in (0, None):
                raise AssertionError(f"server exit {server.returncode}: {server.stderr.read().decode()}")


if __name__ == "__main__":
    main()
