# TinyMqBroker

[English](README.en.md)

TinyMqBroker 是一个教学导向的 C++17 单机消息队列 Broker 项目。当前代码已经完成 Phase 1 Reactor TCP 网络库、Phase 2 二进制 frame 协议和 FlatBuffers Codec、Phase 3 append-only segmented log 存储、Phase 4 Topic / Partition 路由、Phase 5 Consumer Group 和长轮询、Phase 6 MPSC 队列和批量写入 pipeline，并演进到 Phase 7：benchmark 驱动的性能优化。

长期目标是实现一个自包含的单机 MQ Broker，覆盖：

- Reactor 网络模型，one loop per thread
- 二进制请求/响应协议
- append-only segmented log 存储
- Topic / Partition 路由
- 拉模型 Consumer Group 和长轮询
- MPSC append 队列和单 writer 批量提交
- benchmark 驱动的性能优化

## 当前状态

Phase 1 已完成网络基础闭环，Phase 2 已落地协议 schema 和 Codec 单元测试，Phase 3 已落地单分区 append-only segmented log、segment roll、重启恢复和 fetch 单元测试。Phase 4 新增 broker 路由层，把 Produce / Fetch / Metadata 请求接到多 topic、多 partition 存储上。Phase 5 新增 Consumer Group offset commit / fetch，以及不阻塞 IO loop 的长轮询 fetch。Phase 6 把 partition append 改为多 producer 入队、单 writer 批量 drain 的写入 pipeline，同时保持 Produce 成功后再返回 offset 的同步语义。Phase 7 开始用 benchmark 定位并优化 Fetch 路径，目前已去掉 fetch 二次编码并复用 segment 读取流。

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

Linux 下 `EventLoop` 使用 `epoll` + `eventfd`。macOS 下使用 `kqueue` + `pipe` 作为兼容实现，方便本地开发和 smoke test；核心设计仍按 Linux 网络服务器模型组织。

## 目录结构

```text
include/tinymq/base/        基础工具
include/tinymq/net/         网络库接口
include/tinymq/protocol/    协议层接口
include/tinymq/storage/     存储层接口
include/tinymq/broker/      Broker 路由层接口
src/net/                    网络库实现
src/protocol/               协议层实现
src/storage/                存储层实现
src/broker/                 Broker 路由层实现
schema/broker_protocol.fbs  FlatBuffers schema
examples/echo_server.cpp    基于 TcpServer 的 echo server
examples/echo_client.cpp    简单阻塞式 smoke-test client
examples/echo_bench.cpp     非阻塞 benchmark client，输出延迟分位数
examples/broker_server.cpp  Produce / Fetch / Metadata broker server 示例
benchmarks/codec_bench.cpp  协议层 microbenchmark
benchmarks/storage_bench.cpp 存储层和批量写入 microbenchmark
benchmarks/broker_bench.cpp Broker 路由、Consumer Group 和长轮询 microbenchmark
tests/buffer_test.cpp       Buffer 基础单元测试
tests/codec_test.cpp        Codec 半包/粘包单元测试
tests/storage_test.cpp      append-only segmented log 单元测试
tests/broker_test.cpp       Topic / Partition 路由和协议 handler 单元测试
docs/PHASE1.md              Phase 1 教学说明和验收指南
docs/PHASE2.md              Phase 2 协议说明和验收指南
docs/PHASE3.md              Phase 3 存储说明和验收指南
docs/PHASE4.md              Phase 4 路由说明和验收指南
docs/PHASE5.md              Phase 5 Consumer Group 和长轮询说明
docs/PHASE6.md              Phase 6 MPSC 队列和批量写入说明
docs/PHASE7.md              Phase 7 benchmark 驱动优化说明
```

## 构建

依赖：CMake、C++17 编译器、FlatBuffers `flatc` 和头文件、GoogleTest。可选依赖：Google Benchmark，用于构建 `codec_bench`、`storage_bench` 和 `broker_bench`。

```bash
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

## 快速开始

启动 echo server：

```bash
./build/echo_server --port 8080 --threads 4
```

运行简单 echo client：

```bash
./build/echo_client --server 127.0.0.1:8080 --connections 100 --requests 10
```

启动 Phase 6 broker server：

```bash
./build/broker_server --port 9092 --threads 4 --data-dir data --partitions 3 --append-batch-max-records 64 --append-batch-linger-us 0
```

压测时建议关闭连接日志：

```bash
./build/echo_server --port 8080 --threads 4 --quiet
```

然后运行：

```bash
./build/echo_bench --server 127.0.0.1:8080 --connections 1000 --requests 100 --message-size 256 --connect-batch-size 100 --connect-batch-delay-ms 10
```

做 10K 连接稳定性测试前，先提高 fd 上限：

```bash
ulimit -n 20000
./build/echo_bench --server 127.0.0.1:8080 --connections 10000 --requests 1 --message-size 256 --connect-batch-size 100 --connect-batch-delay-ms 10
```

## Benchmark 快照

当前本地 loopback benchmark，使用 Phase 1 echo server 测得。`echo_bench` 先分批建立所有连接，连接稳定后再开始计时统计：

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

10K 连接稳定性检查也已通过：

```text
Client: ./build/echo_bench --server 127.0.0.1:18086 --connections 10000 --requests 1 --message-size 256 --connect-batch-size 100 --connect-batch-delay-ms 10

connected=10000
completed=10000/10000
failed_connections=0
```

这些数据来自本地开发机的 smoke/validation run，不代表最终性能上限。后续会在 Linux 环境下继续补充更标准的 Phase 1 benchmark。

## Sanitizer

AddressSanitizer：

```bash
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DTINYMQ_ENABLE_ASAN=ON
cmake --build build-asan
ctest --test-dir build-asan --output-on-failure
```

ThreadSanitizer：

```bash
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DTINYMQ_ENABLE_TSAN=ON
cmake --build build-tsan
ctest --test-dir build-tsan --output-on-failure
```

`TINYMQ_ENABLE_ASAN` 和 `TINYMQ_ENABLE_TSAN` 不能同时开启。

## Phase 1 设计要点

- `EventLoop` 拥有 poller fd，负责等待事件并分发活跃 `Channel`。
- `Channel` 把 fd 的 readable/writable/close/error 事件映射到 C++ 回调。
- `TcpConnection` 管理 socket、input buffer、output buffer 和连接状态。
- `Buffer` 使用 `reader_index_` / `writer_index_` 保存未消费的 TCP 字节流，为处理半包和粘包打基础。
- `EventLoopThreadPool` 实现 one loop per thread，新连接按 round-robin 分配到 IO loop。
- `queueInLoop` 通过 `eventfd` 或 `pipe` 唤醒阻塞中的 EventLoop，保证跨线程任务在目标 loop 线程执行。

## Phase 2 设计要点

- `schema/broker_protocol.fbs` 定义 Produce、Fetch、Metadata 等请求/响应 payload。
- 线格式为 `Total Length(4 bytes BE) + Message Type(4 bytes BE) + FlatBuffers payload`。
- `Codec::tryParse()` 在数据不足时返回 `nullptr` 且不消费 Buffer，用于处理半包。
- Buffer 中连续存在多条 frame 时，调用方可以循环 `tryParse()` 拆出粘包。
- `ParsedMessage::payload` 指向 Buffer 内部存储，调用方需要在下一次修改 Buffer 前完成解析。
- 如果安装了 Google Benchmark，`benchmarks/codec_bench.cpp` 会构建为 `codec_bench`，用于测试 serialize、单帧 parse、粘包 parse 和 FlatBuffers 字段访问开销。

## Phase 3 设计要点

- `Partition` 表示一个 topic partition，目录格式为 `data/<topic>/partition_<id>/`。
- segment 文件名是 20 位 base offset，例如 `00000000000000000000.log`。
- record 格式为 `Message Length(4 bytes BE) + Timestamp(8 bytes BE) + FlatBuffers Message`。
- `append()` 顺序写 active segment，并返回单调递增 offset。
- active segment 超过大小上限前会 roll 到新 segment。
- 重启时扫描 `.log` 文件，重建内存 record position 并恢复 `nextOffset()`。
- 当前不写 on-disk index；后续可在此基础上追加稀疏 index 或 mmap index。
- 如果安装了 Google Benchmark，`benchmarks/storage_bench.cpp` 会构建为 `storage_bench`，用于测试 append、segment roll、顺序 fetch 和恢复扫描成本。

## Phase 4 设计要点

- `Broker` 管理 topic 到 partition 集合的映射，topic 首次 produce 时按 `default_partitions` 自动创建。
- Produce 显式指定 partition 时直写目标 partition；`partition == -1` 时，有 key 使用稳定 FNV-1a hash，无 key 使用 topic 内 round-robin。
- `BrokerHandler` 验证 Produce / Fetch / Metadata FlatBuffers payload，调用 `Broker` 后序列化对应 response frame。
- `ProduceResponse` 返回 broker 最终选择的 partition 和 offset。
- `FetchResponse` 返回 messages 和 `next_offset`，让 Consumer 可以在空 fetch 或批量 fetch 后继续推进。
- `MetadataRequest(topic="")` 返回所有已创建 topic；指定 topic 时只返回该 topic 的 partition 数。
- `examples/broker_server.cpp` 把 TcpServer、Codec、BrokerHandler 串起来，提供 Phase 4 端到端 smoke-test 入口。
- 如果安装了 Google Benchmark，`benchmarks/broker_bench.cpp` 会构建为 `broker_bench`，用于测试 broker produce 路由、fetch、handler frame、group offset 和 long-poll wake 成本。

## Phase 5 设计要点

- `FetchRequest` 新增 `group` 字段，`start_offset == -1` 且 group 非空时，从该 group committed offset 开始读。
- 新增 OffsetCommit / OffsetFetch 协议，用于提交和查询 `(group, topic, partition)` 对应的消费 offset。
- `Broker` 在内存中维护 group offsets；当前版本重启后不会恢复 offset。
- `FetchRequest.max_wait_ms > 0` 时，如果当前没有可读消息，会进入 long-poll pending 队列。
- Produce 成功后会唤醒同一 topic partition 上的 pending fetch；超时线程负责返回空 fetch 结果。
- `BrokerHandler::handleAsync()` 让 `broker_server` 可以登记长轮询并立即返回，避免阻塞 IO EventLoop。

## Phase 6 设计要点

- `tinymq::MpscQueue<T>` 提供可关闭的多 producer、单 consumer 批量队列。
- `Partition::append()` 现在构造 append request 入队，并等待后台 writer 线程完成落盘后返回 offset。
- 每个 partition 拥有一个 writer 线程，按 `append_batch_max_records` 和 `append_batch_linger` drain 批量请求，再顺序写 active segment。
- `nextOffset()` 只暴露已经提交到 log 的 offset，因此 Fetch、OffsetCommit 和 long poll 不会读到尚未落盘的 pending append。
- `PartitionWriterStats` 暴露批次数、记录数和最大 batch size，用于单元测试和教学观测。
- `broker_server` 支持 `--append-batch-max-records` 和 `--append-batch-linger-us` 配置写入 pipeline。
- 如果安装了 Google Benchmark，`benchmarks/storage_bench.cpp` 会构建并发 producer append case，用于观察 MPSC writer pipeline 的吞吐。

## Phase 7 设计要点

- `FetchResult` 携带 `bytes_read`，由 storage read 路径直接返回真实 record 字节数。
- `Partition::fetch()` 不再为了统计 `max_bytes` 对已读消息二次 FlatBuffers 编码。
- `LogSegment::read()` 复用一次打开的 `std::ifstream`，避免每条 record 都重新打开 segment 文件。
- Phase 7 的首轮优化不改变 wire protocol、offset 语义或 FetchResponse 内容。
- 如果安装了 Google Benchmark，可以用 `storage_bench` 和 `broker_bench` 的 FetchSequential case 对比优化前后吞吐。

## Roadmap

- Phase 2：二进制 frame 协议和 FlatBuffers schema
- Phase 3：append-only segmented log（基础版已完成）
- Phase 4：Topic / Partition 路由（基础版已完成）
- Phase 5：Consumer Group 和长轮询（基础版已完成）
- Phase 6：MPSC 队列和批量写入 pipeline（基础版已完成）
- Phase 7：benchmark 驱动的性能优化（Fetch 路径首轮优化已完成）
