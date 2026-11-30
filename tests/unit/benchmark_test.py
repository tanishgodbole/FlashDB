#!/usr/bin/env python3
"""Unit tests for the RESP benchmark client and its measurements."""

import argparse
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmarks"))
import benchmark


class BenchmarkClientTests(unittest.TestCase):
    def test_encode_binary_safe_command(self):
        self.assertEqual(
            benchmark.encode("SET", b"a\x00b"),
            b"*2\r\n$3\r\nSET\r\n$3\r\na\x00b\r\n",
        )

    def test_parse_simple_string(self):
        self.assertEqual(self.read_frame(b"+PONG\r\n"), (b"+", b"PONG"))

    def test_parse_error_reply(self):
        self.assertEqual(self.read_frame(b"-ERR bad\r\n"), (b"-", b"ERR bad"))

    def test_parse_integer_reply(self):
        self.assertEqual(self.read_frame(b":-17\r\n"), -17)

    def test_parse_null_bulk_reply(self):
        self.assertIsNone(self.read_frame(b"$-1\r\n"))

    def test_parse_binary_bulk_reply(self):
        self.assertEqual(self.read_frame(b"$3\r\na\x00b\r\n"), b"a\x00b")

    def test_parse_nested_array_reply(self):
        self.assertEqual(
            self.read_frame(b"*3\r\n:4\r\n$1\r\nx\r\n*-1\r\n"),
            [4, b"x", None],
        )

    def test_reject_bad_bulk_terminator(self):
        with self.assertRaises(ValueError):
            self.read_frame(b"$1\r\nx!!")

    def test_percentiles_use_nearest_rank(self):
        self.assertEqual(benchmark.percentile([4, 1, 3, 2], 0.50), 2)
        self.assertEqual(benchmark.percentile([4, 1, 3, 2], 0.95), 4)

    def test_parse_target(self):
        self.assertEqual(benchmark.parse_target("redis=localhost:6380"),
                         ("redis", "localhost", 6380))

    def test_reject_malformed_target(self):
        with self.assertRaises(argparse.ArgumentTypeError):
            benchmark.parse_target("localhost")

    def test_reject_out_of_range_target_port(self):
        for target in ("db=localhost:0", "db=localhost:65536"):
            with self.subTest(target=target):
                with self.assertRaises(argparse.ArgumentTypeError):
                    benchmark.parse_target(target)

    @staticmethod
    def read_frame(frame):
        class FrameSocket:
            def __init__(self, data):
                self.data = bytearray(data)

            def recv(self, count):
                result = bytes(self.data[:count])
                del self.data[:count]
                return result

        return benchmark.read_resp(FrameSocket(frame))


if __name__ == "__main__":
    unittest.main()
