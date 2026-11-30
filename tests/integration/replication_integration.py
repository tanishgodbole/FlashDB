#!/usr/bin/env python3
"""Exercise primary to two replica synchronization, reconnect, and recovery."""

import os
import socket
import subprocess
import sys
import tempfile
import time


def reserve_ports(count):
    sockets = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def encode(*args):
    parts = [f"*{len(args)}\r\n".encode()]
    for arg in args:
        value = arg if isinstance(arg, bytes) else str(arg).encode()
        parts.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    return b"".join(parts)


def read_exact(sock, count):
    data = bytearray()
    while len(data) < count:
        part = sock.recv(count - len(data))
        if not part:
            raise AssertionError("server closed before a complete RESP response")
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
        return kind, read_line(sock)
    if kind == b":":
        return int(read_line(sock))
    if kind == b"$":
        length = int(read_line(sock))
        if length == -1:
            return None
        value = read_exact(sock, length)
        assert read_exact(sock, 2) == b"\r\n"
        return value
    if kind == b"*":
        length = int(read_line(sock))
        return [read_resp(sock) for _ in range(length)]
    raise AssertionError(f"unexpected RESP prefix: {kind!r}")


def command(port, *args):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
        sock.settimeout(10)
        sock.sendall(encode(*args))
        return read_resp(sock)


def start_server(executable, port, directory, replicaof=None):
    args = [executable, str(port), "--data-dir", directory,
            "--fsync", "always", "--snapshot-interval", "1"]
    if replicaof is not None:
        args.extend(("--replicaof", f"127.0.0.1:{replicaof}"))
    process = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError(f"server exited at startup: {process.stderr.read().decode()}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return process
        except OSError:
            time.sleep(0.02)
    process.kill()
    process.wait()
    raise AssertionError("server did not open its client port")


def stop_server(process):
    if process.poll() is None:
        process.send_signal(2)
        process.wait(timeout=6)
    if process.returncode != 0:
        raise AssertionError(f"server shutdown status {process.returncode}: {process.stderr.read().decode()}")


def wait_for(predicate, message, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except (OSError, TimeoutError):
            pass
        time.sleep(0.05)
    raise AssertionError(message)


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: replication_integration.py /path/to/flashdb-server")
    primary_port, replica1_port, replica2_port = reserve_ports(3)
    processes = []
    with tempfile.TemporaryDirectory(prefix="flashdb-replication-") as root:
        primary_dir = os.path.join(root, "primary")
        replica1_dir = os.path.join(root, "replica1")
        replica2_dir = os.path.join(root, "replica2")
        os.makedirs(primary_dir)
        os.makedirs(replica1_dir)
        os.makedirs(replica2_dir)
        try:
            primary = start_server(sys.argv[1], primary_port, primary_dir)
            processes.append(primary)
            replica1 = start_server(sys.argv[1], replica1_port, replica1_dir, primary_port)
            processes.append(replica1)
            replica2 = start_server(sys.argv[1], replica2_port, replica2_dir, primary_port)
            processes.append(replica2)

            assert command(replica1_port, "SET", "forbidden", "value") == (
                b"-", b"ERR READONLY replica does not accept writes")
            assert command(primary_port, "SET", "string", "replicated") == (b"+", b"OK")
            assert command(primary_port, "INCR", "counter") == 1
            assert command(primary_port, "HSET", "hash", "field", "value") == 1
            assert command(primary_port, "ZADD", "zset", "2.5", "member") == 1
            large_value = b"x" * (8 * 1024 * 1024)
            assert command(primary_port, "SET", "large", large_value) == (b"+", b"OK")
            assert command(primary_port, "SET", "expires", "soon") == (b"+", b"OK")
            assert command(primary_port, "EXPIRE", "expires", "3") == 1

            for port in (replica1_port, replica2_port):
                wait_for(lambda p=port: command(p, "GET", "string") == b"replicated",
                         "initial sync did not replicate string")
                wait_for(lambda p=port: command(p, "GET", "counter") == b"1",
                         "initial sync did not replicate counter")
                wait_for(lambda p=port: command(p, "HGET", "hash", "field") == b"value",
                         "initial sync did not replicate hash field")
                wait_for(lambda p=port: command(p, "ZSCORE", "zset", "member") == b"2.5",
                         "initial sync did not replicate sorted-set member")
                wait_for(lambda p=port: command(p, "GET", "large") == large_value,
                         "large AOF record did not replicate")

            wait_for(lambda: command(replica1_port, "GET", "expires") is None and
                     command(replica2_port, "GET", "expires") is None,
                     "absolute expiry was not applied on both replicas", timeout=6)
            time.sleep(1.1)

            stop_server(replica1)
            processes.remove(replica1)
            assert command(primary_port, "INCR", "counter") == 2
            replica1 = start_server(sys.argv[1], replica1_port, replica1_dir, primary_port)
            processes.append(replica1)
            wait_for(lambda: command(replica1_port, "GET", "counter") == b"2",
                     "restarted replica did not catch up from its durable offset")

            stop_server(primary)
            processes.remove(primary)
            primary = start_server(sys.argv[1], primary_port, primary_dir)
            processes.append(primary)
            assert command(primary_port, "SET", "after-reconnect", "yes") == (b"+", b"OK")
            for port in (replica1_port, replica2_port):
                wait_for(lambda p=port: command(p, "GET", "after-reconnect") == b"yes",
                         "replica did not reconnect after primary restart")

            print("PASS: initial sync to two replicas, read-only writes, all data types, TTL, replica restart offset, primary reconnect")
        finally:
            for process in processes:
                if process.poll() is None:
                    process.send_signal(2)
                    try:
                        process.wait(timeout=6)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()


if __name__ == "__main__":
    main()
