#!/usr/bin/env python3
"""Verify AOF and snapshot recovery by cleanly restarting the TCP server."""

import os
import socket
import subprocess
import sys
import tempfile
import time


def reserve_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def encode(*args):
    data = [f"*{len(args)}\r\n".encode()]
    for arg in args:
        value = str(arg).encode()
        data.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    return b"".join(data)


def read_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        part = sock.recv(size - len(data))
        if not part:
            raise AssertionError("connection closed before complete RESP response")
        data.extend(part)
    return bytes(data)


def read_line(sock):
    data = bytearray()
    while not data.endswith(b"\r\n"):
        data.extend(read_exact(sock, 1))
    return bytes(data[:-2])


def read_resp(sock):
    kind = read_exact(sock, 1)
    if kind in (b"+", b"-"):
        return (kind, read_line(sock))
    if kind == b":":
        return int(read_line(sock))
    if kind == b"$":
        length = int(read_line(sock))
        if length == -1:
            return None
        result = read_exact(sock, length)
        assert read_exact(sock, 2) == b"\r\n"
        return result
    if kind == b"*":
        length = int(read_line(sock))
        return [read_resp(sock) for _ in range(length)]
    raise AssertionError(f"unexpected RESP prefix {kind!r}")


def start_server(executable, port, directory, max_memory=None):
    args = [executable, str(port), "--data-dir", directory, "--fsync", "always",
            "--snapshot-interval", "1"]
    if max_memory is not None:
        args.extend(("--max-memory", str(max_memory)))
    process = subprocess.Popen(
        args, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
    )
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError(f"server exited during startup: {process.stderr.read().decode()}")
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.1).close()
            return process
        except OSError:
            time.sleep(0.02)
    process.kill()
    process.wait()
    raise AssertionError("server failed to listen")


def command(sock, *args):
    sock.sendall(encode(*args))
    return read_resp(sock)


def stop_server(process):
    if process.poll() is None:
        process.send_signal(2)
        process.wait(timeout=5)
    if process.returncode != 0:
        raise AssertionError(f"server shutdown returned {process.returncode}: {process.stderr.read().decode()}")


def crash_server(process):
    process.kill()
    process.wait(timeout=5)
    assert process.returncode == -9, f"expected SIGKILL crash, got {process.returncode}"


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: persistence_integration.py /path/to/flashdb-server")
    port = reserve_port()
    with tempfile.TemporaryDirectory(prefix="flashdb-restart-data-") as directory:
        processes = []
        try:
            first = start_server(sys.argv[1], port, directory)
            processes.append(first)
            with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                assert command(sock, "SET", "persist:string", "saved") == (b"+", b"OK")
                assert command(sock, "SET", "persist:counter", "0") == (b"+", b"OK")
                assert command(sock, "INCR", "persist:counter") == 1
                assert command(sock, "HSET", "persist:hash", "f", "v") == 1
                assert command(sock, "ZADD", "persist:zset", "3.5", "m") == 1
                assert command(sock, "SET", "persist:deleted", "x") == (b"+", b"OK")
                assert command(sock, "DEL", "persist:deleted") == 1
                assert command(sock, "SET", "persist:ttl", "expires later") == (b"+", b"OK")
                assert command(sock, "EXPIRE", "persist:ttl", "5") == 1
                assert command(sock, "TTL", "persist:ttl") in (4, 5)

            snapshot_path = os.path.join(directory, "snapshot.rdb")
            deadline = time.monotonic() + 5
            while not os.path.exists(snapshot_path) and time.monotonic() < deadline:
                if first.poll() is not None:
                    raise AssertionError(f"server exited before snapshot: {first.stderr.read().decode()}")
                time.sleep(0.05)
            assert os.path.exists(snapshot_path), "periodic snapshot was not created"
            with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                assert command(sock, "INCR", "persist:counter") == 2
            crash_server(first)

            second = start_server(sys.argv[1], port, directory)
            processes.append(second)
            with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                assert command(sock, "GET", "persist:string") == b"saved"
                assert command(sock, "GET", "persist:counter") == b"2"
                assert command(sock, "HGET", "persist:hash", "f") == b"v"
                assert command(sock, "ZSCORE", "persist:zset", "m") == b"3.5"
                assert command(sock, "GET", "persist:deleted") is None
                assert command(sock, "TTL", "persist:ttl") > 0
            stop_server(second)
            processes.remove(second)

            with tempfile.TemporaryDirectory(prefix="flashdb-eviction-data-") as eviction_dir:
                low_memory = start_server(sys.argv[1], port, eviction_dir, max_memory=140)
                processes.append(low_memory)
                with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                    assert command(sock, "SET", "a", "1") == (b"+", b"OK")
                    assert command(sock, "SET", "b", "2") == (b"+", b"OK")
                    assert command(sock, "GET", "a") == b"1"
                    assert command(sock, "SET", "c", "3") == (b"+", b"OK")
                    assert command(sock, "GET", "b") is None
                    assert command(sock, "GET", "a") == b"1"
                stop_server(low_memory)
                processes.remove(low_memory)
                recovered = start_server(sys.argv[1], port, eviction_dir, max_memory=140)
                processes.append(recovered)
                with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                    assert command(sock, "GET", "b") is None
                    assert command(sock, "GET", "a") == b"1"
                    assert command(sock, "GET", "c") == b"3"
            print("PASS: AOF and snapshot recovery, absolute TTL recovery, LRU eviction and eviction recovery")
        finally:
            for process in processes:
                if process.poll() is None:
                    process.send_signal(2)
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()


if __name__ == "__main__":
    main()
