# TinyMqBroker

[English](README.en.md)

TinyMqBroker 是一个教学导向的 C++17 单机消息队列 Broker 项目。当前代码处于 Phase 1：已经实现一个小型 Reactor 风格 TCP 网络库，并提供 echo server/client/benchmark 工具，用来在进入 MQ 协议、存储、Topic 路由和 Consumer Group 之前，先验证网络基础能力。

长期目标是实现一个自包含的单机 MQ Broker，覆盖：

- Reactor 网络模型，one loop per thread
- 二进制请求/响应协议
- append-only segmented log 存储
- Topic / Partition 路由
- 拉模型 Consumer Group 和长轮询
- benchmark 驱动的性能优化

## 当前状态

Phase 1 已完成基础闭环。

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
src/net/                    网络库实现
examples/echo_server.cpp    基于 TcpServer 的 echo server
examples/echo_client.cpp    简单阻塞式 smoke-test client
examples/echo_bench.cpp     非阻塞 benchmark client，输出延迟分位数
tests/buffer_test.cpp       Buffer 基础单元测试
docs/PHASE1.md              Phase 1 教学说明和验收指南
```

## 构建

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

## Roadmap

- Phase 2：二进制 frame 协议和 FlatBuffers schema
- Phase 3：append-only segmented log
- Phase 4：Topic / Partition 路由
- Phase 5：Consumer Group 和长轮询
- Phase 6：MPSC 队列和批量写入 pipeline
- Phase 7：benchmark 驱动的性能优化
