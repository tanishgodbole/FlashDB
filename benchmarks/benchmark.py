#!/usr/bin/env python3
"""Comparable RESP latency/throughput benchmark for FlashDB and Redis."""

import argparse
import concurrent.futures
import csv
import datetime as dt
import math
import platform
import socket
import statistics
import sys
import threading
import time
import uuid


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
            raise ConnectionError("server closed during RESP response")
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
        size = int(read_line(sock))
        if size == -1:
            return None
        value = read_exact(sock, size)
        if read_exact(sock, 2) != b"\r\n":
            raise ValueError("malformed bulk string terminator")
        return value
    if kind == b"*":
        size = int(read_line(sock))
        if size == -1:
            return None
        return [read_resp(sock) for _ in range(size)]
    raise ValueError(f"unsupported RESP response type: {kind!r}")


def execute(sock, *args):
    sock.sendall(encode(*args))
    result = read_resp(sock)
    if isinstance(result, tuple) and result[0] == b"-":
        raise RuntimeError(result[1].decode(errors="replace"))
    return result


def parse_target(value):
    try:
        label, address = value.split("=", 1)
        host, port = address.rsplit(":", 1)
        port = int(port)
        if not label or not host or not 1 <= port <= 65535:
            raise ValueError
        return label, host, port
    except ValueError as error:
        raise argparse.ArgumentTypeError("target must be NAME=HOST:PORT") from error


def operation(sock, mode, key, value):
    if mode == "PING":
        result = execute(sock, "PING")
        if result != (b"+", b"PONG"):
            raise RuntimeError(f"unexpected PING response: {result!r}")
    elif mode == "INCR":
        execute(sock, "INCR", key)
    else:
        execute(sock, "SET", key, value)
        result = execute(sock, "GET", key)
        if result != value.encode():
            raise RuntimeError("SET/GET value mismatch")


def percentile(samples, fraction):
    ordered = sorted(samples)
    return ordered[max(0, math.ceil(fraction * len(ordered)) - 1)]


def memory_from_info(sock):
    info = execute(sock, "INFO")
    if not isinstance(info, bytes):
        return ""
    values = {}
    for line in info.decode(errors="replace").splitlines():
        if ":" in line and not line.startswith("#"):
            key, value = line.split(":", 1)
            values[key] = value
    for field in ("used_memory_bytes", "used_memory"):
        try:
            return int(values[field])
        except (KeyError, ValueError):
            pass
    return ""


def measure(target, clients, operations, mode, warmup):
    label, host, port = target
    prefix = f"bench:{uuid.uuid4().hex}"
    ready = threading.Barrier(clients + 1)
    start = threading.Barrier(clients + 1)

    def client_work(client_id):
        key = f"{prefix}:{client_id}"
        value = "flashdb-benchmark-value"
        samples = []
        with socket.create_connection((host, port), timeout=10) as sock:
            sock.settimeout(30)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if mode == "INCR":
                execute(sock, "SET", key, "0")
            for _ in range(warmup):
                operation(sock, mode, key, value)
            ready.wait(timeout=30)
            start.wait(timeout=30)
            for _ in range(operations):
                before = time.perf_counter_ns()
                operation(sock, mode, key, value)
                samples.append((time.perf_counter_ns() - before) / 1_000_000)
        return samples

    with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as executor:
        futures = [executor.submit(client_work, index) for index in range(clients)]
        ready.wait(timeout=45)
        started = time.perf_counter()
        start.wait(timeout=45)
        per_client = [future.result(timeout=180) for future in futures]
        elapsed = time.perf_counter() - started

    samples = [latency for client_samples in per_client for latency in client_samples]
    with socket.create_connection((host, port), timeout=10) as sock:
        sock.settimeout(10)
        memory = memory_from_info(sock)
        keys = [f"{prefix}:{client_id}" for client_id in range(clients)]
        if mode != "PING":
            execute(sock, "DEL", *keys)
    count = clients * operations
    return {
        "target": label,
        "clients": clients,
        "command": mode,
        "operations_per_client": operations,
        "logical_operations": count,
        "commands_per_operation": 2 if mode == "SETGET" else 1,
        "elapsed_seconds": round(elapsed, 6),
        "throughput_ops_per_second": round(count / elapsed, 2),
        "average_latency_ms": round(statistics.fmean(samples), 5),
        "p50_latency_ms": round(percentile(samples, 0.50), 5),
        "p95_latency_ms": round(percentile(samples, 0.95), 5),
        "p99_latency_ms": round(percentile(samples, 0.99), 5),
        "reported_memory_bytes": memory,
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "platform": platform.platform(),
        "python": platform.python_version(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", action="append", required=True, type=parse_target,
                        help="NAME=HOST:PORT; pass FlashDB and Redis endpoints for comparison")
    parser.add_argument("--clients", default="1,10,50,100",
                        help="comma-separated concurrent client counts (default: 1,10,50,100)")
    parser.add_argument("--operations", type=int, default=1000,
                        help="measured logical operations per client and client-count case")
    parser.add_argument("--warmup", type=int, default=100,
                        help="unmeasured warmup operations per connection")
    parser.add_argument("--command", choices=("PING", "INCR", "SETGET"), default="PING")
    parser.add_argument("--output", help="append CSV rows to this path; stdout remains a CSV stream")
    args = parser.parse_args()
    try:
        client_counts = [int(item) for item in args.clients.split(",")]
        if not client_counts or any(item <= 0 for item in client_counts):
            raise ValueError
    except ValueError:
        parser.error("--clients must contain positive comma-separated integers")
    if args.operations <= 0 or args.warmup < 0:
        parser.error("--operations must be positive and --warmup non-negative")

    rows = []
    for target in args.target:
        for clients in client_counts:
            row = measure(target, clients, args.operations, args.command, args.warmup)
            rows.append(row)
            print(f"measured {target[0]} clients={clients}: "
                  f"{row['throughput_ops_per_second']:.2f} ops/s, "
                  f"p99={row['p99_latency_ms']:.5f} ms", file=sys.stderr)

    fields = list(rows[0])
    writer = csv.DictWriter(sys.stdout, fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)
    if args.output:
        with open(args.output, "a", newline="", encoding="utf-8") as output:
            writer = csv.DictWriter(output, fieldnames=fields)
            if output.tell() == 0:
                writer.writeheader()
            writer.writerows(rows)


if __name__ == "__main__":
    main()
