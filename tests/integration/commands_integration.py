#!/usr/bin/env python3
"""Network-level RESP checks for Phase 2 commands."""

import socket
import subprocess
import sys
import tempfile
import time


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
    if kind in (b"+", b"-"):
        return ("error" if kind == b"-" else "simple", read_line(sock))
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
        if length == -1:
            return None
        return [read_resp(sock) for _ in range(length)]
    raise AssertionError(f"unknown RESP prefix: {kind!r}")


def encode_command(*args):
    parts = [f"*{len(args)}\r\n".encode()]
    for arg in args:
        value = arg if isinstance(arg, bytes) else str(arg).encode()
        parts.extend((f"${len(value)}\r\n".encode(), value, b"\r\n"))
    return b"".join(parts)


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: commands_integration.py /path/to/flashdb-server")
    assert encode_command("ZSCORE", "ordered", b"first") == (
        b"*3\r\n$6\r\nZSCORE\r\n$7\r\nordered\r\n$5\r\nfirst\r\n"
    ), "RESP command encoder must preserve byte-string members"
    port = reserve_port()
    data_directory = tempfile.TemporaryDirectory(prefix="flashdb-commands-data-")
    server = subprocess.Popen([sys.argv[1], str(port), "--data-dir", data_directory.name], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    client = None
    try:
        deadline = time.monotonic() + 5
        while True:
            if server.poll() is not None:
                raise AssertionError(f"server exited at startup: {server.stderr.read().decode()}")
            try:
                client = socket.create_connection(("127.0.0.1", port), timeout=5)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise AssertionError("server did not start listening")
                time.sleep(0.02)

        def command(*args):
            client.sendall(encode_command(*args))
            return read_resp(client)

        assert command("PING") == ("simple", b"PONG")
        assert command("SET", "key", "value") == ("simple", b"OK")
        assert command("GET", "key") == b"value"
        assert command("GET", "missing") is None
        assert command("EXISTS", "key", "missing") == 1
        assert command("INCR", "number") == 1
        assert command("DECR", "number") == 0
        assert command("DEL", "key", "number", "missing") == 2

        assert command("HSET", "hash", "field-a", "alpha", "field-b", "beta") == 2
        assert command("HSET", "hash", "field-a", "updated") == 0
        assert command("HGET", "hash", "field-a") == b"updated"
        all_fields = command("HGETALL", "hash")
        assert dict(zip(all_fields[::2], all_fields[1::2])) == {b"field-a": b"updated", b"field-b": b"beta"}

        assert command("ZADD", "ordered", 1, "first", 2, "last", 2, "middle") == 3
        assert command("ZSCORE", "ordered", "first") == b"1"
        assert command("ZSCORE", "ordered", "last") == b"2"
        assert command("ZSCORE", "ordered", "middle") == b"2"
        assert command("ZADD", "score-update", 1, "member") == 1
        assert command("ZADD", "score-update", 3, "member") == 0
        assert command("ZSCORE", "score-update", "member") == b"3"
        assert command("ZSCORE", "ordered", "not-present") is None
        ordered = command("ZRANGE", "ordered", 0, -1)
        assert len(ordered) == 3
        assert command("ZSCORE", "ordered", "last") == command("ZSCORE", "ordered", "middle"), \
            "fixture must retain an equal-score tie"
        ordered_scores = [float(command("ZSCORE", "ordered", member)) for member in ordered]
        assert ordered_scores == sorted(ordered_scores), "ZRANGE must return ascending scores"
        for index in range(1, len(ordered)):
            if ordered_scores[index - 1] == ordered_scores[index]:
                assert ordered[index - 1] < ordered[index], "equal scores must use ascending lexical member order"
        assert command("ZRANGE", "ordered", 0, 0) == ordered[:1], "start rank is inclusive"
        assert command("ZRANGE", "ordered", 1, 1) == ordered[1:2], "stop rank is inclusive"
        assert command("ZRANGE", "ordered", -1, -1) == ordered[-1:], "negative -1 selects the final rank"
        assert command("ZRANGE", "ordered", 20, 30) == [], "out-of-range ranks return an empty array"
        assert command("ZSCORE", "ordered", "last") == b"2"
        assert command("ZRANGE", "empty-set", 0, -1) == [], "empty sorted set returns an empty array"
        info = command("INFO")
        assert isinstance(info, bytes) and b"keys:" in info and b"hash_keys:1" in info

        assert command("HGET", "absent-hash", "field") is None
        assert command("ZRANGE", "absent-set", 0, -1) == []
        wrong_type = command("GET", "hash")
        assert wrong_type[0] == "error" and b"WRONGTYPE" in wrong_type[1]
        malformed = command("HSET", "hash", "lonely-field")
        assert malformed[0] == "error" and b"wrong number" in malformed[1]
        print("PASS: all Phase 2 commands over TCP/RESP2")
    finally:
        if client is not None:
            client.close()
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
