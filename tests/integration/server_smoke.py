#!/usr/bin/env python3
"""End-to-end Phase 1 socket, buffering, and shutdown checks."""

import socket
import subprocess
import sys
import tempfile
import time


def reserve_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def read_exact(sock, size, deadline=None):
    result = bytearray()
    while len(result) < size:
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("total socket read deadline expired")
            sock.settimeout(remaining)
        chunk = sock.recv(size - len(result))
        if not chunk:
            raise AssertionError(f"connection closed after {len(result)} of {size} bytes")
        result.extend(chunk)
    return bytes(result)


def connect_when_ready(server, port):
    deadline = time.monotonic() + 5
    last_error = None
    while time.monotonic() < deadline:
        if server.poll() is not None:
            raise AssertionError(f"server exited during startup with code {server.returncode}")
        try:
            return socket.create_connection(("127.0.0.1", port), timeout=5)
        except OSError as error:
            last_error = error
            time.sleep(0.02)
    raise AssertionError(f"server did not accept connections: {last_error}")


def check_partial_request(server, port):
    with connect_when_ready(server, port) as sock:
        sock.settimeout(0.2)
        sock.sendall(b"*1\r\n$4\r\nPI")
        try:
            unexpected = sock.recv(1)
            raise AssertionError(f"server replied to incomplete command: {unexpected!r}")
        except TimeoutError:
            pass
        sock.settimeout(5)
        sock.sendall(b"NG\r\n")
        assert read_exact(sock, 7) == b"+PONG\r\n"


def check_pipelining(server, port):
    with connect_when_ready(server, port) as sock:
        sock.sendall(b"*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nPING\r\n$2\r\nok\r\n")
        assert read_exact(sock, 15) == b"+PONG\r\n$2\r\nok\r\n"


def check_large_response(server, port):
    payload_size = 16 * 1024 * 1024
    payload = b"x" * payload_size
    header = f"*2\r\n$4\r\nPING\r\n${payload_size}\r\n".encode()
    terminator = b"\r\n"
    print(
        f"large request: header={header!r}, payload_bytes={len(payload)}, "
        f"terminator={terminator!r}, total_bytes={len(header) + len(payload) + len(terminator)}",
        file=sys.stderr,
    )
    with connect_when_ready(server, port) as sock:
        # Pause reads while sending a reply much larger than the usual Linux
        # TCP send buffer. Then drain through a constrained (but not tiny)
        # receive window, forcing the server to resume after EAGAIN without
        # making the test depend on thousands of very small TCP windows.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 64 * 1024)
        sock.sendall(header)
        for offset in range(0, payload_size, 65536):
            sock.sendall(payload[offset:offset + 65536])
        sock.sendall(terminator)
        time.sleep(0.25)

        expected_prefix = f"${payload_size}\r\n".encode()
        # The prefix should become readable promptly once draining starts;
        # a longer separate budget allows for the full backpressured body.
        sock.settimeout(5)
        assert read_exact(sock, len(expected_prefix)) == expected_prefix
        body_deadline = time.monotonic() + 30
        remaining = payload_size
        expected_chunk = b"x" * 65536
        while remaining:
            amount = min(remaining, len(expected_chunk))
            assert read_exact(sock, amount, body_deadline) == expected_chunk[:amount]
            remaining -= amount
        assert read_exact(sock, 2, body_deadline) == b"\r\n"


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: server_smoke.py /path/to/flashdb-server")
    port = reserve_port()
    trace_log = tempfile.TemporaryFile(mode="w+t")
    data_directory = tempfile.TemporaryDirectory(prefix="flashdb-smoke-data-")
    server = subprocess.Popen(
        [sys.argv[1], str(port), "--data-dir", data_directory.name],
        stdout=trace_log, stderr=trace_log, text=True,
    )
    try:
        check_partial_request(server, port)
        print("PASS: partial request read")
        check_pipelining(server, port)
        print("PASS: pipelined commands on one connection")
        check_large_response(server, port)
        print("PASS: 16 MiB response completed across nonblocking writes")

        server.send_signal(2)  # SIGINT, same signal sent by Ctrl+C in the terminal.
        try:
            return_code = server.wait(timeout=5)
        except subprocess.TimeoutExpired as error:
            server.kill()
            server.wait()
            raise AssertionError("server did not shut down after SIGINT") from error
        stdout, stderr = server.communicate()
        if return_code != 0:
            raise AssertionError(f"server exited with {return_code}; stdout={stdout!r}; stderr={stderr!r}")
        print("PASS: graceful SIGINT shutdown (exit 0)")
    except BaseException:
        if server.poll() is None:
            server.kill()
            server.wait()
        trace_log.flush()
        trace_log.seek(0)
        diagnostics = trace_log.read()
        if diagnostics:
            print("--- server I/O diagnostics ---", file=sys.stderr)
            print(diagnostics, file=sys.stderr, end="")
        raise
    finally:
        if server.poll() is None:
            server.kill()
            server.wait()
        trace_log.close()
        data_directory.cleanup()


if __name__ == "__main__":
    main()
