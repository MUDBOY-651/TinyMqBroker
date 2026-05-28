# Phase 7 - Benchmark 驱动的 Fetch 路径优化

## 为什么做这个

Phase 6 通过 MPSC queue 和单 partition writer pipeline 改善了多 producer 同写一个 partition 的竞争，但 benchmark 也暴露出另一个更直接的热点：顺序 Fetch 的吞吐偏低。

Phase 7 先不扩大协议面，而是用 microbenchmark 找出 Fetch 路径上的确定性 CPU / IO 浪费，再做小步优化并记录前后数据。

## 当前优化范围

本阶段已完成两个 Fetch 路径优化：

- 瓶颈 1：`Partition::fetch()` 不再为了统计 `max_bytes` 对已读取消息二次 FlatBuffers 编码
- 瓶颈 2：`LogSegment::read()` 复用单个 `std::ifstream`，不再每条 record 都重新打开 segment 文件

这两个优化都不改变 wire protocol、offset 语义或 FetchResponse 内容。

## 瓶颈 1 - 去掉 Fetch 二次编码

优化前，`LogSegment::read()` 已经知道每条 record 的真实 `record_bytes`，但 `Partition::fetch()` 在聚合 segment 结果时又调用：

```cpp
LogSegment::serializedRecordSize(message)
```

这个函数会重新 FlatBuffers encode 一遍 `StoredMessage`，只为估算 `max_bytes` 消耗量。Phase 7 改为让 `FetchResult` 携带 `bytes_read`，由读取 record 的地方直接累计真实字节数。

结果：

- 少一次 per-message encode
- `max_bytes` 统计更贴近磁盘 record 真实大小
- Fetch API 外部语义不变

## 瓶颈 2 - 复用 Fetch 输入流

优化前，`LogSegment::read()` 每读一条 record 都调用 `readRecordAt()`，而 `readRecordAt()` 内部会创建新的 `std::ifstream`。顺序 fetch 10000 条消息时，会重复打开同一个 segment 文件 10000 次。

Phase 7 改为：

```text
LogSegment::read()
  -> 打开一次 std::ifstream
  -> 循环 readRecordAt(input, position, expected_offset)
```

`readRecordAt()` 只负责 `seekg()`、读取 header / payload 和 decode，不再打开文件。

## Benchmark 方法

```bash
cmake --build build --target storage_bench broker_bench

./build/storage_bench \
  --benchmark_filter='PartitionFetchSequential' \
  --benchmark_min_time=0.01s \
  --benchmark_repetitions=3 \
  --benchmark_report_aggregates_only=true

./build/broker_bench \
  --benchmark_filter='BrokerFetchSequential' \
  --benchmark_min_time=0.01s \
  --benchmark_repetitions=3 \
  --benchmark_report_aggregates_only=true
```

环境：

```text
Date: 2026-05-28
OS: Darwin 24.1.0 arm64
Compiler: Apple clang 15.0.0
```

本机运行时 Google Benchmark 打印了 macOS CPU metadata / thread affinity warning。该 warning 只影响 CPU 频率等元信息，不影响 benchmark 主体计时。

## Benchmark 结果

### Storage Fetch

| Case | Phase 6 baseline median | After bottleneck 1 | After bottleneck 2 | Total speedup |
| --- | ---: | ---: | ---: | ---: |
| `PartitionFetchSequential/1000/256` | 29679 us | 24055 us | 9796 us | +203.0% |
| `PartitionFetchSequential/10000/256` | 276940 us | 231137 us | 91226 us | +203.6% |
| `PartitionFetchSequential/1000/1024` | 50529 us | 36460 us | 21866 us | +131.1% |

### Broker Fetch

| Case | Phase 6 baseline median | After bottleneck 1 | After bottleneck 2 | Total speedup |
| --- | ---: | ---: | ---: | ---: |
| `BrokerFetchSequential/1000/256` | 30019 us | 23763 us | 9274 us | +223.7% |
| `BrokerFetchSequential/10000/256` | 276168 us | 228398 us | 92911 us | +197.2% |
| `BrokerFetchSequential/1000/1024` | 50071 us | 36773 us | 21994 us | +127.7% |

### Bottleneck 2 增量收益

相对于“瓶颈 1”优化后，复用 input stream 的增量收益：

| Case | Bottleneck 1 median | Bottleneck 2 median | Incremental speedup |
| --- | ---: | ---: | ---: |
| `PartitionFetchSequential/1000/256` | 24055 us | 9796 us | +145.6% |
| `PartitionFetchSequential/10000/256` | 231137 us | 91226 us | +153.4% |
| `PartitionFetchSequential/1000/1024` | 36460 us | 21866 us | +66.7% |
| `BrokerFetchSequential/1000/256` | 23763 us | 9274 us | +156.2% |
| `BrokerFetchSequential/10000/256` | 228398 us | 92911 us | +145.8% |
| `BrokerFetchSequential/1000/1024` | 36773 us | 21994 us | +67.2% |

## 结果解读

1. Fetch 热点主要在 storage 层。

   `BrokerFetchSequential` 和 `PartitionFetchSequential` 的提升幅度接近，说明 broker 路由层不是这组 benchmark 的主要瓶颈。

2. 去掉二次编码能稳定减少 CPU 浪费。

   瓶颈 1 对 256B 和 1024B payload 都有效，说明 `serializedRecordSize()` 的 per-message encode 成本在 fetch 聚合路径上不可忽略。

3. 每条 record 打开一次文件是更大的浪费。

   瓶颈 2 的增量收益最高超过 150%。顺序 scan 应该复用同一个文件句柄；后续如果改成 `pread()`、持久 reader fd 或 mmap，还可以继续减少 stream / seek 开销。

4. 小消息收益更明显。

   256B payload 的总提升约 2 倍，1024B payload 的提升约 1.3 倍。payload 越小，固定控制流、文件打开、decode 和对象构造成本占比越高，因此优化固定开销的收益越明显。

## 验收

```bash
cmake --build build
ctest --test-dir build --output-on-failure
git diff --check
```

当前测试覆盖：

- 原有 append / fetch round trip
- oversized record 仍然可以在 `max_bytes` 很小时返回一条记录
- `FetchResult::bytes_read` 等于真实 record serialized size

## 后续优化方向

- `LogSegment::read()` 改为复用读取 buffer，减少 header / record vector 分配
- 使用 `pread()` 避免 iostream 状态机和 seekg 开销
- 引入 mmap 或 page-cache friendly 的 segment reader
- FetchResponse 构造阶段减少 `StoredMessage` 到 FlatBuffers response 的二次 payload copy
- Append 路径做 encode-once 和真正 batch write / writev

## 做完后面试怎么聊

可以这样讲：

“Phase 7 我先用 benchmark 定位 Fetch 路径。第一处问题是 Partition 聚合 FetchResult 时为了算 max_bytes 又把消息重新 FlatBuffers encode 一遍，我改成读取层直接返回真实 bytes_read。第二处问题是 LogSegment 顺序 scan 时每条 record 都重新打开 ifstream，我改成 read() 打开一次并复用。两个改动不改变协议和 offset 语义，但 storage fetch 和 broker fetch 的顺序读取 benchmark 都提升到原来的两到三倍左右。”
