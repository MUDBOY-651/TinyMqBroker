# Phase 3 - Append-Only Segmented Log

## 为什么做这个

MQ Broker 的核心存储模式是顺序写、按 offset 顺序读。Producer 写入后，Broker 只需要把消息追加到 partition 的末尾；Consumer 读取时从某个 offset 开始向后 scan。因此 Phase 3 不引入 B+Tree、LSM-Tree 或自定义 page cache，而是先实现一个薄的 append-only segmented log。

这一层的目标是为 Phase 4 的 Produce / Fetch 链路提供稳定的单分区持久化能力：

- append 后返回单调递增 offset
- segment 达到大小上限后自动 roll
- Broker 重启后扫描 `.log` 文件恢复 `next_offset`
- Consumer 可以从任意可读 offset 顺序 fetch
- 删除旧 segment 后，`firstOffset()` 会前移到新的可读边界

## 存储布局

当前 `Partition` 表示一个 topic partition，目录布局为：

```text
data/
└── orders/
    └── partition_0/
        ├── 00000000000000000000.log
        ├── 00000000000000001000.log
        └── 00000000000000002000.log
```

文件名是该 segment 的 base offset，固定为 20 位十进制数字加 `.log` 后缀。最后一个 segment 是 active segment，负责后续 append。

## Record 格式

每条记录在 `.log` 文件中按以下格式顺序追加：

```text
+--------------------+--------------------+----------------------------+
| Message Length     | Timestamp          | FlatBuffers Message        |
| 4 bytes big-endian | 8 bytes big-endian | N bytes                    |
+--------------------+--------------------+----------------------------+
```

`FlatBuffers Message` 使用现有 schema 中的 `Message` table：

```text
Message {
  offset: long
  key: [ubyte]
  payload: [ubyte]
  timestamp: long
}
```

header 中的 timestamp 和 FlatBuffers Message 内的 timestamp 会在读取时校验一致。当前版本不写 on-disk index；进程启动时扫描 segment 文件，重建内存中的 record position 列表。

## 核心接口

新增模块：

```text
include/tinymq/storage/Records.h
include/tinymq/storage/LogSegment.h
include/tinymq/storage/Partition.h
src/storage/LogSegment.cpp
src/storage/Partition.cpp
```

`Partition` 是 Phase 4 会直接使用的主要接口：

```cpp
tinymq::storage::PartitionOptions options;
options.data_dir = "data";
options.topic = "orders";
options.partition_id = 0;
options.segment_max_bytes = 64 * 1024 * 1024;

tinymq::storage::Partition partition(options);

int64_t offset = partition.append("key", "payload");
auto result = partition.fetch(0, 1024 * 1024);
partition.flush();
```

语义说明：

- `append()` 分配当前 `nextOffset()`，写入 active segment，然后返回 offset。
- active segment 如果无法容纳下一条 record，会先 roll 出新 segment。
- `fetch(start_offset, max_bytes)` 从 `max(start_offset, firstOffset())` 开始读。
- 如果第一条 record 本身超过 `max_bytes`，仍返回这一条，避免 Consumer 因参数过小而无法前进。
- `trimBefore(offset)` 只删除整个旧 segment，并且始终保留 active segment。
- `flush()` 只 flush C++ stream / 内核缓冲，不做 `fsync`。

## 刷盘策略

默认 append 不每条 `fsync`。这符合 Phase 3 的教学目标：先走通顺序写和 OS page cache 路径，接受极端断电时丢失最后一小段尚未刷盘的数据。后续可以在此基础上加：

- `flush_interval_ms`：定期 `fsync`
- group commit：多条消息合并刷盘
- per-topic 或 per-partition durability 配置

## 验收

```bash
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

新增测试：

```text
tests/storage_test.cpp
```

覆盖：

- append 后按 offset 顺序 fetch
- key / payload 支持二进制字节
- active segment 达到大小上限前自动 roll
- 重启后扫描 segment 恢复 `firstOffset()` / `nextOffset()`
- `trimBefore()` 删除旧 segment 后仍能从新的 `firstOffset()` 读取
- 单条 record 大于 `max_bytes` 时仍返回一条，保证 Consumer 可以推进 offset

## Benchmark

Phase 3 的 benchmark 只关注存储层 microbenchmark，不包含网络、协议 decode 或端到端 Broker p99。新增 benchmark 文件：

```text
benchmarks/storage_bench.cpp
```

它使用 Google Benchmark，覆盖：

- `BM_PartitionAppend`：单 partition 顺序 append 成本，不主动 `fsync`
- `BM_PartitionAppendWithRoll`：小 segment 下频繁 roll 的 append 成本
- `BM_PartitionFetchSequential`：从 offset 0 开始顺序 fetch 的吞吐
- `BM_PartitionRecover`：重新构造 `Partition` 时扫描 `.log` 文件恢复 `nextOffset()` 的成本

如果本机安装了 Google Benchmark，CMake 会自动生成 `storage_bench` target：

```bash
cmake -S . -B build
cmake --build build --target storage_bench
./build/storage_bench --benchmark_min_time=0.01s
```

这类结果受 SSD、文件系统、OS page cache 和后台 IO 影响明显，适合作为本地观察和优化前后对比，不适合作为 `ctest` 的 correctness gate。

当前本地样例结果：

```text
Command: ./build/storage_bench --benchmark_min_time=0.01s
Date: 2026-05-24
OS: Darwin 24.1.0 arm64
Compiler: AppleClang 15.0.0

BM_PartitionAppend/128                      15.6 us   106.594k msg/s   13.0119 MiB/s
BM_PartitionAppend/256                      16.5 us    64.4309k msg/s  15.7302 MiB/s
BM_PartitionAppend/1024                     41.6 us    24.3543k msg/s  23.7835 MiB/s
BM_PartitionAppend/4096                      154 us     6.66046k msg/s 26.0174 MiB/s

BM_PartitionAppendWithRoll/256               101 us    10.0648k msg/s   2.45723 MiB/s
BM_PartitionAppendWithRoll/1024              129 us     7.82215k msg/s  7.63882 MiB/s

BM_PartitionFetchSequential/1000/256       28207 us    35.8925k msg/s   8.76281 MiB/s
BM_PartitionFetchSequential/10000/256     272836 us    36.8376k msg/s   8.99355 MiB/s
BM_PartitionFetchSequential/1000/1024      50092 us    20.1284k msg/s  19.6567 MiB/s

BM_PartitionRecover/1000/256               10867 us   105.053k msg/s   25.6477 MiB/s
BM_PartitionRecover/10000/256              85738 us   117.554k msg/s   28.6998 MiB/s
```

本机运行时 Google Benchmark 打印了 macOS CPU metadata / thread affinity warning。该 warning 只影响 CPU 频率等元信息，不影响 benchmark 主体计时。

### Benchmark 结果解读

这组结果主要体现出以下规律：

1. 普通 append 随 payload 增大而变慢，但 MiB/s 上升。

   ```text
   BM_PartitionAppend/128      15.6 us   13.0119 MiB/s
   BM_PartitionAppend/4096      154 us   26.0174 MiB/s
   ```

   `BM_PartitionAppend` 包含 `StoredMessage` 构造、FlatBuffers `Message` 编码、record header 写入和 `ofstream::write()`。payload 越大，单条耗时越高；同时每条消息的固定成本被更大的 payload 摊薄，因此字节吞吐反而上升。

2. 频繁 roll 的成本明显高于普通 append。

   ```text
   BM_PartitionAppend/256              16.5 us
   BM_PartitionAppendWithRoll/256       101 us
   ```

   `BM_PartitionAppendWithRoll` 使用很小的 segment，使每条消息几乎都会创建新 `.log` 文件。这个场景放大了文件创建、打开和目录元数据更新成本。真实默认配置下 segment 是 64 MiB，roll 成本会被大量 append 摊薄；这个 benchmark 更适合观察“最坏 roll 路径”。

3. 顺序 fetch 基本随消息数线性增长。

   ```text
   BM_PartitionFetchSequential/1000/256      28207 us
   BM_PartitionFetchSequential/10000/256    272836 us
   ```

   1000 条到 10000 条耗时接近 10 倍，说明当前读取路径符合顺序 scan 的线性模型。绝对吞吐仍偏保守，因为当前实现会把每条 record decode 成 `StoredMessage`，并复制 key / payload 到 `std::vector<uint8_t>`，这是教学版 materialize 路径，不是最终零拷贝 fetch 路径。

4. 1024-byte payload 的 fetch 字节吞吐高于 256-byte payload。

   ```text
   BM_PartitionFetchSequential/1000/256       8.76281 MiB/s
   BM_PartitionFetchSequential/1000/1024     19.6567 MiB/s
   ```

   这和 append 类似：record header、FlatBuffers verifier、对象构造和函数调用都有固定开销。payload 变大后，固定开销被更多数据摊薄，所以 MiB/s 更高，但 messages/s 更低。

5. recovery 扫描也呈线性，且比完整 fetch 更轻。

   ```text
   BM_PartitionRecover/1000/256      10867 us
   BM_PartitionRecover/10000/256     85738 us
   ```

   recovery 会扫描 `.log` 文件并重建内存 `record_positions_`，同时校验 FlatBuffers record。它不需要把结果返回给 Consumer，因此比 fetch 少了一些结果聚合成本。这个结果说明 Phase 3 当前的“启动扫描恢复”策略在小规模数据下足够简单直接；后续数据量变大时，可以通过稀疏 index 或 checkpoint 降低启动扫描成本。

总体结论：

```text
普通 append 路径能跑通顺序写 baseline；
频繁 roll 是明显慢路径，但默认大 segment 会摊薄它；
fetch 和 recovery 都符合按消息数线性 scan 的模型；
当前 fetch 是教学版 materialize 实现，后续优化空间主要在批量 read、复用文件句柄、减少 payload copy 和增加稀疏 index。
```

## 做完后面试怎么聊

可以这样讲：

“Phase 3 我实现了单 partition 的 append-only segmented log。每个 segment 文件名是 base offset，文件内部是 `len + timestamp + FlatBuffers Message` 的连续 record。写入只做顺序 append，读从 offset 开始顺序 scan。启动时扫描 `.log` 文件恢复内存 record position 和 `next_offset`，所以不需要额外元数据文件也能恢复。当前没有 on-disk index，后续如果 fetch by offset 成本变高，可以加稀疏 index 或 mmap index。”

如果被问为什么不每条消息 `fsync`：

“每条 `fsync` 会把延迟和吞吐打得很低。MQ 通常允许在默认配置下依赖 OS page cache，极端断电时丢最后一小段数据。如果业务要更强持久性，可以用定期 fsync 或 group commit，在延迟和可靠性之间做配置化权衡。”
