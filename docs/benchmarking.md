# Benchmarking

`benchmarks/benchmark.py` is a RESP client benchmark for a running FlashDB or
Redis endpoint. It supports `PING`, `INCR`, and combined `SET`/`GET` workloads.
For every client count it opens persistent TCP connections, performs warmup,
starts clients through a barrier, verifies responses, and reports logical
operations per second, elapsed time, mean latency, p50/p95/p99 latency, and
server-reported memory from `INFO` when that server exposes it. The CSV includes
target label, workload, client and operation counts, timestamp, OS, and Python
version. `SETGET` counts one logical operation for a SET+GET pair; its command
count is reported separately.

Build and run identical workloads against FlashDB and Redis on the same Linux
host, with both servers configured comparably and no unrelated load:

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
./build/flashdb-server 6379 --data-dir ./bench-flashdb --fsync no
# In another terminal, start a local Redis server on 6380.
python3 benchmarks/benchmark.py \
  --target flashdb=127.0.0.1:6379 --target redis=127.0.0.1:6380 \
  --clients 1,10,50,100 --operations 10000 --warmup 1000 \
  --command PING --output benchmark-results.csv
```

Repeat with `--command INCR` and `--command SETGET`. These workloads are
destructive only to uniquely prefixed benchmark keys, which the tool deletes
after each client-count run. Use an isolated test instance. Record the exact
host CPU, kernel, compiler/build type, server options, Redis version, and load
alongside results before making comparisons. Results are hardware- and
configuration-dependent; no performance result is embedded here because a
benchmark must be run on the target host before it can be reported.

CTest includes `benchmark-cli` to verify the command-line entry point and
`stress-integration`, which exercises 100 clients issuing 20,000 pipelined
increments with integrity checks. The stress test is not a substitute for the
latency benchmark.
