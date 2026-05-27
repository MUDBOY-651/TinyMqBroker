# TinyMqBroker

[中文](README.md)

TinyMqBroker is a teaching-oriented C++17 project that builds a single-node message queue broker from scratch. The current codebase has completed the Phase 1 Reactor-style TCP networking library, the Phase 2 binary framing protocol and FlatBuffers Codec, Phase 3 append-only segmented log storage, Phase 4 topic and partition routing, Phase 5 consumer groups and long polling, Phase 6 MPSC queues and a batched writer pipeline, and has moved into Phase 7: benchmark-driven performance optimization.

The long-term target is a self-contained single-node MQ broker covering:

- Reactor networking with one loop per thread
- Binary request/response protocol
- Append-only segmented log storage
- Topic and partition routing
- Pull-based consumer groups with long polling
- MPSC append queues with single-writer batched commits
- Benchmark-driven performance work

## Current Status

Phase 1 has a working end-to-end network loop. Phase 2 has protocol schema and Codec unit tests in place. Phase 3 now has a single-partition append-only segmented log with segment rolling, restart recovery, and fetch unit tests. Phase 4 adds a broker routing layer that connects Produce / Fetch / Metadata requests to multi-topic, multi-partition storage. Phase 5 adds consumer-group offset commit / fetch and long polling without blocking IO loops. Phase 6 moves partition appends to a multi-producer, single-writer batched pipeline while preserving the synchronous Produce response semantics. Phase 7 starts benchmark-driven optimization on the Fetch path; the current round removes duplicate fetch-side encoding and reuses the segment input stream.

```text
Producer / Client
      |
      v
 TCP connection
      |
      v
Acceptor on base EventLoop
      |
      v
EventLoopThreadPool
      |
      v
TcpConnection on IO EventLoop
      |
      v
Channel + Buffer + callbacks
```

On Linux, `EventLoop` uses `epoll` and `eventfd`. On macOS, the same abstraction is backed by `kqueue` and `pipe` so the project can be developed and smoke-tested locally.

## Repository Layout

```text
include/tinymq/base/        Common base utilities
include/tinymq/net/         Networking library interfaces
include/tinymq/protocol/    Protocol layer interfaces
include/tinymq/storage/     Storage layer interfaces
include/tinymq/broker/      Broker routing interfaces
src/net/                    Networking library implementation
src/protocol/               Protocol layer implementation
src/storage/                Storage layer implementation
src/broker/                 Broker routing implementation
schema/broker_protocol.fbs  FlatBuffers schema
examples/echo_server.cpp    TcpServer-based echo server
examples/echo_client.cpp    Simple blocking smoke-test client
examples/echo_bench.cpp     Nonblocking benchmark client with latency percentiles
examples/broker_server.cpp  Produce / Fetch / Metadata broker server example
benchmarks/codec_bench.cpp  Protocol-layer microbenchmark
benchmarks/storage_bench.cpp Storage-layer and batched-write microbenchmark
benchmarks/broker_bench.cpp Broker routing, consumer-group, and long-polling microbenchmark
tests/buffer_test.cpp       Basic Buffer unit test
tests/codec_test.cpp        Codec unit tests for partial and sticky packets
tests/storage_test.cpp      Append-only segmented log unit test
tests/broker_test.cpp       Topic / partition routing and protocol handler unit test
docs/PHASE1.md              Phase 1 teaching notes and validation guide
docs/PHASE2.md              Phase 2 protocol notes and validation guide
docs/PHASE3.md              Phase 3 storage notes and validation guide
docs/PHASE4.md              Phase 4 routing notes and validation guide
docs/PHASE5.md              Phase 5 consumer group and long-polling notes
docs/PHASE6.md              Phase 6 MPSC queue and batched writer notes
docs/PHASE7.md              Phase 7 benchmark-driven optimization notes
```

## Build

Dependencies: CMake, a C++17 compiler, FlatBuffers `flatc` and headers, and GoogleTest. Optional dependency: Google Benchmark for building `codec_bench`, `storage_bench`, and `broker_bench`.

```bash
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

## Quick Start

Start the echo server:

```bash
./build/echo_server --port 8080 --threads 4
```

Run the simple echo client:

```bash
./build/echo_client --server 127.0.0.1:8080 --connections 100 --requests 10
```

Start the Phase 6 broker server:

```bash
./build/broker_server --port 9092 --threads 4 --data-dir data --partitions 3 --append-batch-max-records 64 --append-batch-linger-us 0
```

For benchmark runs, start the server with connection logs disabled:

```bash
./build/echo_server --port 8080 --threads 4 --quiet
```

Then run:

```bash
./build/echo_bench --server 127.0.0.1:8080 --connections 1000 --requests 100 --message-size 256 --connect-batch-size 100 --connect-batch-delay-ms 10
```

For a 10K connection stability check, raise the fd limit first:

```bash
ulimit -n 20000
./build/echo_bench --server 127.0.0.1:8080 --connections 10000 --requests 1 --message-size 256 --connect-batch-size 100 --connect-batch-delay-ms 10
```

## Benchmark Snapshot

Current local loopback benchmark, measured with the Phase 1 echo server. `echo_bench` establishes all connections in batches before starting measured latency collection:

```text
Date: 2026-05-24
OS: Darwin 24.1.0 arm64
Compiler: AppleClang 15.0.0
Server: ./build/echo_server --port 18085 --threads 4 --quiet
Client: ./build/echo_bench --server 127.0.0.1:18085 --connections 1000 --requests 10 --message-size 256 --connect-batch-size 100 --connect-batch-delay-ms 10

connected=1000
connect_warmup_ms=147.33
completed=10000/10000
failed_connections=0
duration_ms=104.278
throughput_req_per_s=95897.5
p50_us=6861
p95_us=17059
p99_us=19518
max_us=19943
```

The 10K connection stability check also passes:

```text
Client: ./build/echo_bench --server 127.0.0.1:18086 --connections 10000 --requests 1 --message-size 256 --connect-batch-size 100 --connect-batch-delay-ms 10

connected=10000
completed=10000/10000
failed_connections=0
```

These numbers come from local development-machine smoke/validation runs, not from a final tuned Linux benchmark environment. More standardized Phase 1 benchmark data will be added later.

## Sanitizers

AddressSanitizer:

```bash
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DTINYMQ_ENABLE_ASAN=ON
cmake --build build-asan
ctest --test-dir build-asan --output-on-failure
```

ThreadSanitizer:

```bash
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DTINYMQ_ENABLE_TSAN=ON
cmake --build build-tsan
ctest --test-dir build-tsan --output-on-failure
```

`TINYMQ_ENABLE_ASAN` and `TINYMQ_ENABLE_TSAN` are mutually exclusive.

## Phase 1 Design Notes

- `EventLoop` owns the poller fd and dispatches active `Channel` objects.
- `Channel` maps fd readiness events to C++ callbacks.
- `TcpConnection` owns the socket, input buffer, output buffer, and connection state.
- `Buffer` uses `reader_index_` and `writer_index_` to preserve unread TCP bytes across reads, which is the base for handling packet fragmentation and coalescing.
- `EventLoopThreadPool` implements one loop per thread; accepted connections are assigned round-robin to IO loops.
- `queueInLoop` plus `eventfd` or `pipe` wakes a blocked event loop so cross-thread tasks run in the target loop thread.

## Phase 2 Design Notes

- `schema/broker_protocol.fbs` defines Produce, Fetch, Metadata, and related request/response payloads.
- The wire format is `Total Length(4 bytes BE) + Message Type(4 bytes BE) + FlatBuffers payload`.
- `Codec::tryParse()` returns `nullptr` without consuming Buffer data when a full frame is not available yet.
- When multiple frames are already in Buffer, callers can loop on `tryParse()` to split sticky packets.
- `ParsedMessage::payload` points into Buffer storage and must be consumed before the Buffer is modified again.
- When Google Benchmark is installed, `benchmarks/codec_bench.cpp` builds as `codec_bench` to measure serialize, single-frame parse, sticky-frame parse, and FlatBuffers field access costs.

## Phase 3 Design Notes

- `Partition` represents one topic partition under `data/<topic>/partition_<id>/`.
- Segment filenames are 20-digit base offsets, for example `00000000000000000000.log`.
- The record format is `Message Length(4 bytes BE) + Timestamp(8 bytes BE) + FlatBuffers Message`.
- `append()` writes sequentially to the active segment and returns a monotonically increasing offset.
- The active segment rolls before the next record would exceed the configured size limit.
- On restart, `.log` files are scanned to rebuild in-memory record positions and recover `nextOffset()`.
- The current version does not write an on-disk index; a sparse or mmap index can be added later.
- When Google Benchmark is installed, `benchmarks/storage_bench.cpp` builds as `storage_bench` to measure append, segment roll, sequential fetch, and recovery scan costs.

## Phase 4 Design Notes

- `Broker` owns the topic-to-partition mapping and creates `default_partitions` partitions on first produce.
- Explicit produce requests write to the requested partition; `partition == -1` uses stable FNV-1a key hashing when a key is present and per-topic round-robin otherwise.
- `BrokerHandler` verifies Produce / Fetch / Metadata FlatBuffers payloads, calls `Broker`, and serializes response frames.
- `ProduceResponse` includes the final partition and offset selected by the broker.
- `FetchResponse` includes messages and `next_offset`, so consumers can advance after empty or batched fetches.
- `MetadataRequest(topic="")` returns all created topics; a non-empty topic returns that topic's partition count.
- `examples/broker_server.cpp` connects TcpServer, Codec, and BrokerHandler as a Phase 4 end-to-end smoke-test entry point.
- When Google Benchmark is installed, `benchmarks/broker_bench.cpp` builds as `broker_bench` to measure broker produce routing, fetch, handler frame, group offset, and long-poll wake costs.

## Phase 5 Design Notes

- `FetchRequest` now carries `group`; when `start_offset == -1` and group is non-empty, Broker reads from that group's committed offset.
- OffsetCommit / OffsetFetch protocol messages commit and query the offset for a `(group, topic, partition)` tuple.
- `Broker` stores group offsets in memory; the current baseline does not recover them after restart.
- When `FetchRequest.max_wait_ms > 0` and no message is readable yet, the fetch is placed into a long-poll pending queue.
- Successful produce wakes pending fetches for the same topic partition; a timeout thread returns empty fetch results when deadlines expire.
- `BrokerHandler::handleAsync()` lets `broker_server` register long polls and return immediately, avoiding IO EventLoop blocking.

## Phase 6 Design Notes

- `tinymq::MpscQueue<T>` provides a closeable multi-producer, single-consumer batch queue.
- `Partition::append()` now enqueues an append request and waits until the background writer has committed it before returning the offset.
- Each partition owns one writer thread, which drains batches using `append_batch_max_records` and `append_batch_linger`, then writes sequentially to the active segment.
- `nextOffset()` exposes only committed log offsets, so Fetch, OffsetCommit, and long polling never observe pending appends.
- `PartitionWriterStats` exposes batch count, record count, and max batch size for tests and teaching-oriented inspection.
- `broker_server` accepts `--append-batch-max-records` and `--append-batch-linger-us` to tune the write pipeline.
- When Google Benchmark is installed, `benchmarks/storage_bench.cpp` includes a concurrent producer append case for observing MPSC writer pipeline throughput.

## Phase 7 Design Notes

- `FetchResult` carries `bytes_read`, which is reported directly by the storage read path from real record bytes.
- `Partition::fetch()` no longer re-encodes fetched messages just to account for `max_bytes`.
- `LogSegment::read()` reuses one open `std::ifstream`, avoiding a segment file open per record.
- The first Phase 7 optimization round does not change the wire protocol, offset semantics, or FetchResponse contents.
- When Google Benchmark is installed, the FetchSequential cases in `storage_bench` and `broker_bench` can compare throughput before and after each optimization.

## Roadmap

- Phase 2: binary frame protocol and FlatBuffers schema
- Phase 3: append-only segmented log (baseline complete)
- Phase 4: topic and partition routing (baseline complete)
- Phase 5: consumer groups and long polling (baseline complete)
- Phase 6: MPSC queue and batched writer pipeline (baseline complete)
- Phase 7: benchmark-driven optimization (first Fetch-path round complete)
