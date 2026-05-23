# Phase 1 - Reactor 网络基础库

## 为什么做这个

MQ Broker 的第一层瓶颈一定会先出现在网络路径：连接如何接入、fd 事件由哪个线程处理、跨线程任务如何唤醒 IO loop、半包和粘包在哪里解决。Phase 1 先实现一个小而完整的 Reactor 网络库，后续 ProduceRequest / FetchRequest 都只是在这个基础上换业务回调。

本项目目标平台是 Linux，因此核心设计以 epoll + eventfd 为准。为了让当前 macOS 开发机可以本地验证，EventLoop 在 macOS 下使用 kqueue + pipe 做兼容；这不改变 Phase 1 的教学重点。

## 怎么做

当前代码完成了第一版闭环：

- `EventLoop`：每线程一个事件循环，Linux 使用 epoll，macOS 使用 kqueue；`runInLoop/queueInLoop` 支持跨线程投递任务。
- `Channel`：封装 fd 关心的 read/write/close/error 事件，不拥有 fd。
- `Buffer`：vector + read/write index，解决 TCP 字节流的半包/粘包承载问题。
- `Socket/Acceptor`：负责监听 socket、非阻塞 accept、连接 fd 初始化。
- `TcpConnection`：用 `shared_ptr` 管理连接生命周期，读写 buffer 和关闭路径在所属 loop 中执行。
- `TcpServer/EventLoopThreadPool`：acceptor loop 接入连接，round-robin 分配给 IO loop。

构建和 smoke test：

```bash
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
./build/echo_server --port 8080 --threads 4
./build/echo_client --server 127.0.0.1:8080 --connections 100 --requests 10
```

压测和延迟分位数：

```bash
./build/echo_server --port 8080 --threads 4 --quiet
./build/echo_bench --server 127.0.0.1:8080 --connections 1000 --requests 100 --message-size 256 --connect-batch-size 100 --connect-batch-delay-ms 10
```

`echo_bench` 使用非阻塞 socket + `poll()` 管理多连接，先按批次建立所有连接，连接稳定后再开始计时统计。每个连接保持一个 in-flight echo 请求，并输出 `p50_us/p95_us/p99_us/max_us`。做 10K 连接验收前先提高 fd 上限：

```bash
ulimit -n 20000
./build/echo_bench --server 127.0.0.1:8080 --connections 10000 --requests 1 --message-size 256 --connect-batch-size 100 --connect-batch-delay-ms 10
```

Sanitizer 构建：

```bash
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DTINYMQ_ENABLE_ASAN=ON
cmake --build build-asan
ctest --test-dir build-asan --output-on-failure

cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DTINYMQ_ENABLE_TSAN=ON
cmake --build build-tsan
```

## 做完后面试怎么聊

可以围绕三个点展开：

1. `one loop per thread`：连接绑定到一个 IO 线程后，读写事件都在同一个 loop 串行处理，避免 fd 级别锁竞争。
2. `eventfd/pipe wakeup`：跨线程提交任务时，如果目标线程阻塞在 poller 中，需要主动唤醒它执行 pending functors。
3. `Buffer 双指针`：TCP 是字节流，业务层协议必须自己处理半包/粘包；vector + reader/writer index 比环形缓冲区更简单，适合第一版。

下一步的验收重点是把 `echo_bench` 的结果固化到 `BENCHMARK.md`，并补充异常断连客户端，覆盖连接创建/断开路径的 ASan/TSan 验证。
