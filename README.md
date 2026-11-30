# FlashDB

**FlashDB** is a Redis-inspired, RESP2-compatible in-memory database built from scratch in C++20.

It combines a custom storage engine with a Linux event-driven TCP server, concurrent command execution, persistence and recovery, TTL-based expiration, memory management, and primary-replica replication.

The project explores the engineering behind database internals: data structures, networking, concurrency, storage durability, replication, automated testing, and containerized deployment.

## Key Features

- **Custom storage engine:** Separate-chaining hash table and skip-list-based sorted sets.
- **RESP2 server:** Non-blocking TCP server using Linux `epoll`.
- **Concurrency:** Bounded worker pool, ordered per-client execution, and 64 lock stripes.
- **Persistence:** Checksummed append-only file, atomic snapshots, and crash recovery.
- **Memory management:** TTL expiration and key-level LRU eviction.
- **Replication:** Asynchronous primary-replica replication with reconnect and recovery.
- **Testing:** Unit, integration, concurrency, replication, and stress tests.
- **Deployment:** Docker and Docker Compose with one primary and two replicas.

## Architecture

```mermaid
flowchart LR
  Client[redis-cli / RESP2 client] -->|TCP| EventLoop[Non-blocking TCP server]
  EventLoop -->|epoll readiness| Buffers[Per-connection input/output buffers]
  Buffers --> Parser[RESP2 command parser]
  Parser --> WorkQueue[Per-client ordered work queue]
  WorkQueue --> Pool[Bounded worker thread pool]
  Pool --> Dispatcher[Command dispatcher]
  Dispatcher --> Engine[Typed storage engine]
  Engine --> Stripes[64 shared-mutex key stripes]
  Dispatcher --> AOF[Checksummed append-only log]
  AOF --> Snapshot[Atomic periodic snapshot]
  Snapshot --> Recovery[Startup recovery]
  Engine --> Keys[Custom separate-chaining hash table]
  Engine --> Hashes[Custom hash tables for hashes]
  Engine --> ZSets[Custom skip list plus member index]
  Dispatcher --> Serializer[RESP2 serializer]
  Serializer --> Buffers
```

The epoll thread owns each client socket and its input/output buffers. It drains readable sockets until `EAGAIN` and parses all complete pipelined arrays. Complete commands are dispatched to the worker pool; an individual connection has only one active queue-draining task, preserving command and reply order. Workers return serialized replies through an `eventfd` completion queue, and only the epoll thread writes to client sockets. It enables writable notifications while output remains. Incomplete commands remain buffered for the next readiness event. `SIGINT` and `SIGTERM` stop the loop and close active descriptors.

The RESP parser accepts command arrays containing bulk strings, which is the normal encoding used by `redis-cli`. It reports complete, incomplete, or malformed input and returns the exact number of consumed bytes. This lets the networking layer handle pipelining without coupling the parser to sockets.

## Build and run on Ubuntu

```sh
sudo apt-get update
sudo apt-get install -y build-essential cmake python3 redis-tools
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/flashdb-server 6379
```

For a fresh phase acceptance build, run the corresponding `bash scripts/verify-phaseN.sh` from Ubuntu. Each script creates a unique temporary build directory, uses GCC, and runs the complete registered CTest suite. For a normal build, use `bash scripts/verify-suite.sh`.

In another terminal, connect with `redis-cli -p 6379`. Current commands include `PING`, `SET`, `GET`, `DEL`, `EXISTS`, `INCR`, `DECR`, `EXPIRE`, `TTL`, `HSET`, `HGET`, `HGETALL`, `ZADD`, `ZRANGE`, `ZSCORE`, and `INFO`.

## Storage design and complexity

- The custom separate-chaining hash table provides expected O(1) lookup, insertion, and deletion; worst case is O(n) under heavy collisions. Growth rehashes in O(n). Bucket arrays and collision nodes are dynamically allocated and owned with `std::vector` and `std::unique_ptr`.
- Top-level key lookup is expected O(1). `SET`, `GET`, `DEL`, and `EXISTS` are expected O(1) per key, excluding string copy costs. `INFO` is O(number of keys).
- Hash fields use the same custom hash table. `HSET` and `HGET` are expected O(1); `HGETALL` is O(number of fields).
- Sorted sets use a skip list ordered by `(score, member)` and a custom hash-table member index. `ZADD` is expected O(1) for member lookup plus expected O(log n) repositioning; `ZSCORE` is expected O(1); `ZRANGE` is expected O(log n + k) for k returned members. Skip-list height has expected O(log n), with a fixed maximum height of 32.
- AOF append is O(command bytes); recovery is O(snapshot bytes plus journal bytes replayed). Snapshot creation and loading are O(total stored key/value data), including hash fields and sorted-set members.
- Primary replication batch lookup is O(log r + b), where r is the number of retained AOF records and b is the batch size; the in-memory AOF offset index costs O(r) 64-bit offsets plus sequence numbers. Replica recovery is O(local snapshot plus local AOF), then catch-up is proportional to the missing source records.
- Values are held in a `std::variant` of string, hash, or sorted-set types. Skip-list level zero owns nodes through `std::unique_ptr`; upper levels and the member index hold non-owning pointers.
- RESP parsing is O(n) in the bytes of one command; argument storage is owned by the returned command. File descriptors use RAII for listener and epoll handles.

## Phase 3 concurrency model

The epoll thread owns sockets and per-connection output buffers. Complete commands enter a fixed-size worker pool. A connection has at most one active worker drain, so its pipelined commands execute and reply in order while different connections run concurrently. Worker completions go through a mutex-protected queue and Linux `eventfd`; only the epoll thread appends replies and calls `send()`.

The database uses 64 lock stripes selected by key hash. Reads take a shared lock for one stripe; writes take an exclusive lock for one stripe. Multi-key `DEL`, `INFO`, and key counts lock all affected stripes in a consistent ascending order. The default server worker count is bounded between 2 and 16; the TCP stress test opens 100 clients and performs 5,000 concurrent increments.

With AOF enabled, successful write commands also pass through one journal mutex so log sequence order matches the database mutation order and snapshot checkpoint. Reads still use the striped storage locks and do not take the journal mutex. The serialized write path is an explicit tradeoff for persistence correctness and will be measured against the project performance targets.

Run the ThreadSanitizer configuration on Ubuntu with `bash scripts/verify-phase3.sh`. Database value memory can be bounded in Phase 5; per-connection input and queued response memory still have no configured cap or overload control.

## Phase 4 persistence and recovery

The server writes successful `SET`, `DEL`, `INCR`, `DECR`, `HSET`, and `ZADD` commands to `appendonly.aof` in the configured data directory. Each record stores a monotonic sequence, payload length, and CRC-32 around its binary-safe RESP command. Startup restores `snapshot.rdb`, then replays only log records newer than its checkpoint. A truncated trailing AOF header or payload is discarded; a complete record with an invalid header, sequence, RESP payload, or checksum stops startup with an error. Snapshots are checksummed, written to a temporary file, fsynced, and atomically renamed. FlashDB takes an exclusive advisory lock on the AOF file so two server processes cannot use one data directory at the same time.

`--fsync always` syncs each acknowledged append; `--fsync everysec` uses a background sync worker; `--fsync no` leaves sync timing to the operating system. Snapshots run when `--snapshot-interval SECONDS` is positive. Example: `./build/flashdb-server 6379 --data-dir ./data --fsync everysec --snapshot-interval 60`. The default data directory is `./data`, fsync policy is `everysec`, and snapshots are disabled unless an interval is specified. The append-only log is not compacted yet. A crash after a command is appended but before its response reaches the client may recover that command, which is the usual ambiguous outcome for an interrupted request.

Persistence tests cover crash recovery, snapshot plus subsequent AOF replay, deletion recovery, torn trailing AOF truncation, and AOF/snapshot checksum detection. Phase 4 was reported by the project owner as passing 10/10 acceptance tests in Ubuntu.

## Phase 5 TTL and memory management

`EXPIRE key seconds` stores an absolute Unix-millisecond deadline and `TTL key` returns Redis-style whole seconds (`-2` for missing/expired keys and `-1` for keys without an expiry). A background worker checks expiry every 100 ms; reads also remove expired keys lazily. AOF and snapshot recovery preserve the absolute deadline, so downtime counts toward expiry. `SET` replaces prior TTL metadata; in-place `INCR`, `HSET`, and `ZADD` preserve it.

`--max-memory BYTES` enables a key-level all-keys LRU limit; zero (the default) means unlimited. `INFO` reports the estimated bytes, configured ceiling, and expired/evicted key counts. Memory accounting is an estimate of key/value payload and per-object overhead, not allocator RSS. LRU touches are serialized per key shard; eviction chooses the least recently accessed key across 64 shards. Evictions are recorded as AOF `DEL` operations before the write response is returned. Recovery suppresses eviction until replay finishes, then reapplies the configured limit.

The Phase 5 tests cover TTL codes and deadlines, lazy expiration, LRU selection, memory accounting, replay-time eviction, persisted TTL recovery, and eviction recovery. Phase 5 was reported by the project owner as passing all 11/11 Ubuntu acceptance tests.

## Phase 6 primary-replica replication

Start a primary with `./build/flashdb-server 6379 --data-dir ./primary-data`, then two replicas with `./build/flashdb-server 6380 --data-dir ./replica-a --replicaof 127.0.0.1:6379` and `./build/flashdb-server 6381 --data-dir ./replica-b --replicaof 127.0.0.1:6379`. Each replica uses its own data directory and persists every applied source command and its source AOF sequence in its local AOF. The replica reconnects with exponential backoff and requests bounded batches from the primary's retained AOF; an offset is advanced only after the replicated command is applied and its local AOF record succeeds. After restart it restores that offset from its snapshot/AOF, preventing repeated `INCR` operations. Client writes on a replica return a `READONLY` error. This supports a primary with two replicas.

Replication is asynchronous and provides eventual convergence while the replica can reconnect to the same primary with retained AOF history. There is no acknowledgement-based write durability on replicas, quorum, automatic primary election, authentication, TLS, multi-upstream topology, or full-state network snapshot. Since Phase 4 does not compact AOF history, initial sync replays the primary's complete retained write log and is O(AOF history). Use trusted networks, separate data directories, equivalent memory limits, and synchronized clocks for TTL. A replica whose offset predates retained source history needs a fresh data directory and full initial replay.

The replication tests cover bounded AOF batches, read-only replica behavior, persisted offsets across snapshot/restart, two-replica initial sync, all current value types, expiration, primary restart, replica restart, and reconnection. Run the full Ubuntu ThreadSanitizer suite with `bash scripts/verify-phase6.sh`.

## Phase 7 stress testing and benchmarks

`stress-integration` opens 100 simultaneous clients, pipelines 20,000 `INCR`
commands across persistent connections, verifies every ordered reply and checks
the final values. It prints observed elapsed time and throughput as test output;
this is a correctness/stress result, not a Redis comparison. The benchmark
client in `benchmarks/benchmark.py` measures 1, 10, 50, and 100 clients for
`PING`, `INCR`, and `SET`/`GET`, recording throughput, average/p50/p95/p99
latency and `INFO` memory where available. See [benchmarking.md](docs/benchmarking.md)
for repeatable same-host FlashDB/Redis commands and measurement controls.

No performance numbers are claimed until that benchmark has been run on a
specified host against both servers. The original goals of 10,000 operations/s
and p99 below 5 ms are targets, not measured achievements. Run
`bash scripts/verify-phase7.sh` in Ubuntu to perform clean GCC builds and the
complete CTest suite under ThreadSanitizer and Address/UndefinedBehaviorSanitizer.

## Phase 8 packaging and CI

`Dockerfile` builds FlashDB and runs CTest in a build stage, then creates a
non-root runtime image with a persistent `/data` directory and a RESP health
check. `docker-compose.yml` describes one primary and two replicas with
separate named data volumes. Start it with `docker compose up --build`; connect
to the primary at `127.0.0.1:6379`. Stop it with `docker compose down` (named
volumes remain); `docker compose down -v` removes those database volumes.
GitHub Actions workflows are configured for automated Linux builds, CTest execution, ASan/UBSan and ThreadSanitizer checks, and Docker image verification. Local Linux and Docker verification has been completed successfully, with all 15 CTest tests passing.

## Quantified project targets

The project brief sets engineering targets of at least 100 concurrent clients, 10,000 operations/second, p99 latency below 5 ms for a documented local workload, at least 15 supported commands, at least 50 meaningful automated test cases, and one primary with two replicas. These are goals, not measured results. The 100-client concurrency scenario is encoded in an integration test. No throughput, latency, or memory benchmark result is claimed. Phase 7 of the original eight-phase brief measures at 1, 10, 50, and 100 clients and compares against Redis with identical workloads.

## Verification status

The following verification has been completed in an Ubuntu/WSL Linux environment:

| Verification | Result |
|---|---:|
| Linux Release build | Passed |
| Complete CTest suite | 15/15 passed |
| Replication integration test | 20/20 consecutive runs passed |
| Docker build and container smoke test | Passed |
| Primary with two replicas | Healthy; replication verified |

The complete CTest suite covers RESP parsing, hash tables, skip lists, command dispatch, concurrency, persistence, TTL eviction, server behavior, command integration, replication, stress testing, and benchmark tooling.

The Docker smoke test verified a primary and two replicas using separate persistent volumes.

### Performance and measurement status

The project includes a benchmark client that measures `PING`, `INCR`, and `SET`/`GET` workloads at 1, 10, 50, and 100 concurrent clients. It records throughput, average latency, p50, p95, p99, and memory information where available.

No Redis comparison or measured throughput/latency result is claimed yet. The original goals of 10,000 operations/second and p99 latency below 5 ms remain targets, not verified achievements.

### Known limitations

- Replication is asynchronous and provides eventual convergence; it does not implement quorum-based durability or automatic primary election.
- Authentication and TLS are not implemented.
- AOF compaction is not implemented.
- Per-connection input and queued-response memory do not yet have configured limits or overload control.
- `ZRANGE` supports inclusive rank ranges and negative indexes; reverse, `WITHSCORES`, and score-based range options are not implemented.

The GitHub Actions workflows are included in the repository. The local Linux Release build, complete CTest suite (15/15 passed), 20 consecutive replication integration runs, and Docker container smoke test have all been successfully verified.

The server uses Linux APIs (`epoll`, `accept4`, and POSIX sockets), so full build and runtime verification require Ubuntu or another compatible Linux environment.

CTest includes RESP parser, hash table, skip list, and command dispatcher unit tests, plus Python TCP smoke tests for partial reads, pipelining, large responses, shutdown, and command execution. Python 3 is required when tests are enabled.

