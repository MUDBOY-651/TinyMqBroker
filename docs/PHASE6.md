# Phase 6 - MPSC 队列和批量写入 pipeline

## 为什么做这个

Phase 5 的 Produce 路径仍然是请求线程直接进入 `Partition::append()`，拿 partition mutex 后完成 segment roll、FlatBuffers encode 和文件 append。这个模型简单，但当多个 IO 线程同时写同一个 partition 时，所有 producer 都会在存储锁上竞争，每次写入也只能按单条请求推进。

Phase 6 的目标是把同一个 partition 的写入收敛到单 writer：

- 多个 producer 线程只负责构造 append request 并入队
- 每个 partition 一个 writer 线程顺序 drain queue
- writer 一次取出多条请求，批量写入 active segment
- `append()` 仍然等请求提交后再返回 offset，保持协议语义不变
- Fetch / OffsetCommit / long poll 只观察已经提交的 offset

这一步不是最终极致性能版本，而是把 MQ 写路径常见的“多生产者入队，单日志写者提交”结构先落稳。

## 核心实现

新增基础队列：

```text
include/tinymq/base/MpscQueue.h
```

`MpscQueue<T>` 是教学版 MPSC queue：

- `push()` 可被多个 producer 线程调用
- `waitPopBatch(max_items, linger)` 只由一个 consumer 调用
- queue 可以 `close()`，用于 partition 析构时唤醒 writer
- 内部使用 `std::mutex + std::condition_variable + std::deque`

存储层改动：

```text
include/tinymq/storage/Partition.h
src/storage/Partition.cpp
```

`Partition::append()` 现在的路径是：

```text
Producer thread
  -> make AppendRequest
  -> append_queue_.push(request)
  -> wait future

Partition writer thread
  -> waitPopBatch()
  -> lock partition log state
  -> assign offsets in queue order
  -> append records to active segment
  -> complete producer futures
```

offset 在 writer 提交时分配，而不是 producer 入队时预分配。这样即使多个 producer 并发入队，log offset 也永远跟实际写入顺序一致，不会因为线程调度产生洞。

## 配置项

`PartitionOptions` 和 `BrokerOptions` 新增：

```cpp
size_t append_batch_max_records = 64;
std::chrono::microseconds append_batch_linger = std::chrono::microseconds(0);
```

语义：

- `append_batch_max_records`：writer 单次最多 drain 多少条 append request
- `append_batch_linger`：writer 看到第一条请求后，最多额外等待多久来合并更多请求

`broker_server` 对应参数：

```bash
./build/broker_server \
  --port 9092 \
  --threads 4 \
  --data-dir data \
  --partitions 3 \
  --append-batch-max-records 64 \
  --append-batch-linger-us 0
```

默认 `linger=0`，避免单条 Produce 在低负载下主动增加延迟；压测批量吞吐时可以调到几十微秒或几百微秒观察吞吐 / 延迟权衡。

## 可见性语义

Phase 6 明确区分 pending append 和 committed append：

- request 入队后，Fetch 不会立刻看到它
- writer 写入 segment 并推进 `next_offset_` 后，`append()` 才返回 offset
- `nextOffset()` 返回 committed next offset
- `commitOffset()` 仍然只允许提交到当前 committed next offset 以内
- Produce 成功后才触发 long-poll wake，因此 pending fetch 不会被尚未提交的消息唤醒

这保持了 Phase 4 / Phase 5 的外部行为：客户端拿到成功 ProduceResponse 时，消息已经可以被后续 Fetch 读到。

## 验收

```bash
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

新增 / 扩展测试：

```text
tests/storage_test.cpp
```

覆盖：

- 多线程 producer 并发 append 同一个 partition
- 所有返回 offset 连续、无重复、无空洞
- Fetch 能按 committed offset 读出全部消息
- writer stats 记录写入条数和最大 batch size，验证 linger 场景下确实发生批量 drain

## Benchmark

如果安装了 Google Benchmark：

```bash
cmake --build build --target storage_bench
./build/storage_bench --benchmark_filter='PartitionAppendConcurrent|PartitionAppend' --benchmark_min_time=0.01s
```

相关 case：

- `BM_PartitionAppend`：单 producer append，同步等待 writer 提交
- `BM_PartitionAppendWithRoll`：active segment roll 场景
- `BM_PartitionAppendConcurrentProducers`：多个 producer 线程并发写同一个 partition，观察 MPSC writer pipeline

`BM_PartitionAppendConcurrentProducers` 使用 real time 统计；线程创建和启动被放在暂停计时区，计时主体集中在 producer 同时释放后 append 到 writer 提交完成这段路径。

### 本地 Phase 6 benchmark 快照

```text
Command:
  ./build/storage_bench --benchmark_filter='^BM_PartitionAppend/' --benchmark_min_time=0.01s
  ./build/storage_bench --benchmark_filter='PartitionAppend($|Concurrent)' --benchmark_min_time=0.01s

Date: 2026-05-27
OS: Darwin 24.1.0 arm64
Compiler: Apple clang 15.0.0
```

单 producer append：

```text
BM_PartitionAppend/128       21.8 us   197.230k msg/s   24.0759 MiB/s
BM_PartitionAppend/256       32.3 us   114.112k msg/s   27.8593 MiB/s
BM_PartitionAppend/1024      57.8 us    72.430k msg/s   70.7323 MiB/s
BM_PartitionAppend/4096       194 us    29.499k msg/s  115.2320 MiB/s
```

多 producer 同写一个 partition：

```text
BM_PartitionAppendConcurrentProducers/4/100/256/real_time    6878 us   58.154k msg/s   14.1977 MiB/s
BM_PartitionAppendConcurrentProducers/8/100/256/real_time   13248 us   60.385k msg/s   14.7425 MiB/s
BM_PartitionAppendConcurrentProducers/8/100/1024/real_time  36753 us   21.767k msg/s   21.2566 MiB/s
```

本机运行时 Google Benchmark 打印了 macOS CPU metadata / thread affinity warning。该 warning 只影响 CPU 频率等元信息，不影响 benchmark 主体计时。

### MPSC 性能提升对比

为了看 MPSC pipeline 本身带来的变化，使用同一份临时 storage-only harness 分别链接：

- Phase 5 基线：`git HEAD=f6d9a1b`，producer 线程直接调用 `Partition::append()` 持锁写 segment
- Phase 6 默认：MPSC queue + partition writer thread，`append_batch_max_records=64`，`append_batch_linger_us=0`
- Phase 6 linger：同上，但 `append_batch_linger_us=50`

每个 case 跑 3 次，取 wall-clock 中位数；测试只覆盖 storage append 路径，不包含网络、协议解析或 BrokerHandler。

```text
Date: 2026-05-27
OS: Darwin 24.1.0 arm64
Compiler: Apple clang 15.0.0
```

默认 `linger=0` 对比结果：

| Case | Phase 5 direct msg/s | Phase 6 MPSC msg/s | Change |
| --- | ---: | ---: | ---: |
| 1 producer, 256B payload | 63.114k | 41.585k | -34.1% |
| 4 producers, 256B payload | 53.580k | 58.558k | +9.3% |
| 8 producers, 256B payload | 54.264k | 61.883k | +14.0% |
| 8 producers, 1024B payload | 20.404k | 24.669k | +20.9% |

`linger=50us` 对比结果：

| Case | Phase 5 direct msg/s | Phase 6 MPSC linger=50us msg/s | Change |
| --- | ---: | ---: | ---: |
| 1 producer, 256B payload | 63.114k | 10.491k | -83.4% |
| 4 producers, 256B payload | 53.580k | 27.628k | -48.4% |
| 8 producers, 256B payload | 54.264k | 39.379k | -27.4% |
| 8 producers, 1024B payload | 20.404k | 19.584k | -4.0% |

### Benchmark 结果解读

1. MPSC 不是单 producer 加速器。

   单 producer 256B payload 从 63.114k msg/s 降到 41.585k msg/s。原因是 Phase 6 多了 queue push、future wait、writer thread handoff；当没有并发竞争时，这些都是额外成本。

2. MPSC 改善的是多 producer 同写一个 partition 的竞争。

   4 producer 256B 提升 9.3%，8 producer 256B 提升 14.0%，8 producer 1024B 提升 20.9%。这说明把多个 producer 从直接抢 partition 写锁，改成排队交给单 writer 顺序提交，在当前机器和 workload 下能降低一部分锁竞争和写路径抖动。

3. 当前同步 `append()` 模型不适合主动 linger。

   `append_batch_linger_us=50` 在所有 case 都变慢。原因是 producer 仍然同步等待 future，writer 为了攒 batch 的等待时间会直接进入 Produce 延迟。默认保持 `linger=0` 更符合当前同步 API 的延迟目标。

4. 这还不是最终批量写入上限。

   Phase 6 当前只是把请求批量 drain 到 writer 线程，segment append 仍然按 record 逐条 encode / write。后续如果要继续提升吞吐，需要做真正的批量 encode / writev、按累计字节数 batch、异步 Produce API，或者把 mutex 版 MPSC queue 换成更轻量的实现。

## 当前限制

- MPSC queue 是 mutex 版，不是 lock-free queue
- 每个 partition 一个 writer 线程，partition 数很多时需要演进成共享 writer pool
- 当前 batch 只按 record 数限制，没有按累计字节数限制
- `append()` 仍然同步等待提交，尚未提供真正异步 Produce API
- offset / log 没有复制、多副本 quorum 或 fsync 策略
- writer 出现磁盘错误后当前只把本 batch 的未完成请求置为异常，后续还需要更完整的 broker unhealthy 状态管理

## 做完后面试怎么聊

可以这样讲：

“Phase 6 我把 partition 写入从 producer 线程直接持锁 append，改成 MPSC queue 加单 writer pipeline。多个 IO 线程收到 Produce 后只构造 append request 入队，然后同步等待 future；partition writer 线程按 batch drain 请求，按实际写入顺序分配 offset 并顺序写 segment。这样 offset 不会因为并发调度产生空洞，Fetch 和 long poll 也只看 committed next offset。默认 linger 是 0，低负载不额外加延迟；压测吞吐时可以配置 linger 来换更大的 batch。”
