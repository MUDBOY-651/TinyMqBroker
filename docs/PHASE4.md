# Phase 4 - Topic / Partition Routing

## 为什么做这个

Phase 3 已经有了单分区 append-only log，但 MQ Broker 面向客户端时不能只暴露一个日志文件。Producer 需要按 topic 和 partition 写入；Consumer 需要从指定 topic partition 的 offset 开始读取；客户端还需要查询 topic 的 partition 数量来做路由决策。

Phase 4 的目标是把 Phase 2 协议层和 Phase 3 存储层接起来：

- ProduceRequest 路由到目标 topic partition，并返回最终 partition 和 offset
- FetchRequest 从目标 topic partition 顺序读取消息，并返回 next_offset
- MetadataRequest 查询已创建 topic 的 partition 数
- topic 首次 produce 时按默认 partition 数自动创建
- partition = -1 时支持 key hash 路由和无 key round-robin 路由

## 核心模块

新增 broker 层：

```text
include/tinymq/broker/Broker.h
include/tinymq/broker/BrokerHandler.h
src/broker/Broker.cpp
src/broker/BrokerHandler.cpp
```

`Broker` 负责业务路由和存储分区生命周期：

```cpp
tinymq::broker::BrokerOptions options;
options.data_dir = "data";
options.default_partitions = 3;
options.segment_max_bytes = 64 * 1024 * 1024;

tinymq::broker::Broker broker(options);
auto produced = broker.produce("orders", -1, "user-42", "created");
auto fetched = broker.fetch("orders", produced.partition, 0, 1024 * 1024);
auto metadata = broker.metadata("");
```

`BrokerHandler` 负责协议转换：

```text
TCP frame
  -> Codec::tryParse()
  -> BrokerHandler
  -> Broker
  -> Partition
  -> Codec::serialize(response)
```

## 路由语义

Produce：

- `partition >= 0`：写入指定 partition，越界返回 `kInvalidPartition`
- `partition == -1 && key 非空`：对 key 做 FNV-1a hash，稳定映射到某个 partition
- `partition == -1 && key 为空`：按 topic 内 round-robin 分配 partition
- topic 不存在时，首次 produce 会自动创建 `default_partitions` 个 partition

Fetch：

- 只从明确的 topic partition 读取
- topic 不存在返回 `kUnknownTopic`
- partition 越界返回 `kInvalidPartition`
- 成功时返回 `messages` 和 `next_offset`

Metadata：

- `topic == ""`：返回所有已创建 topic
- `topic != ""`：返回单个 topic；不存在时返回 `kUnknownTopic`

## 协议补充

Phase 4 对 schema 做了两个小扩展：

```text
ProduceResponse.partition  // broker 最终选择的 partition
FetchResponse.next_offset  // consumer 下一次 fetch 应该使用的 offset
MetadataResponse.success / error_code
```

这些字段让客户端在自动分区和空 fetch 场景下不需要猜测 Broker 状态。

错误码由 broker 层定义：

```text
0 = kNone
1 = kInvalidRequest
2 = kInvalidTopic
3 = kUnknownTopic
4 = kInvalidPartition
5 = kStorageError
```

## Broker Server 示例

新增 `broker_server` 示例会在 TcpServer 的 message callback 中循环解析 frame，并把 Produce / Fetch / Metadata 请求交给 `BrokerHandler`：

```bash
./build/broker_server --port 9092 --threads 4 --data-dir data --partitions 3
```

参数：

```text
--port 9092
--threads 4
--data-dir data
--partitions 3
--segment-max-bytes 67108864
--quiet
```

这不是最终的生产级 Broker 主程序，还没有 Consumer Group、长轮询、认证或限流；它是 Phase 4 的端到端 smoke-test 入口。

## 验收

```bash
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

新增测试：

```text
tests/broker_test.cpp
```

覆盖：

- 无 key produce 按 round-robin 分配 partition
- 有 key produce 稳定落到同一 partition
- 显式 partition produce 只写目标 partition
- fetch unknown topic / invalid partition 的错误返回
- metadata 按 topic 名稳定排序
- Produce / Fetch / Metadata frame 经 `BrokerHandler` 往返
- invalid partition produce 生成错误响应 frame

## Benchmark

Phase 4 的 benchmark 关注 broker 路由层成本，以及 broker handler 从协议 frame 到 response frame 的端到端处理成本。新增 benchmark 文件：

```text
benchmarks/broker_bench.cpp
```

如果本机安装了 Google Benchmark，CMake 会自动生成 `broker_bench` target：

```bash
cmake -S . -B build
cmake --build build --target broker_bench
./build/broker_bench --benchmark_min_time=0.01s
```

覆盖：

- `BM_BrokerProduceExplicitPartition`：显式 partition produce
- `BM_BrokerProduceKeyHash`：`partition == -1` 且 key 非空时的 hash 路由 produce
- `BM_BrokerProduceRoundRobin`：`partition == -1` 且 key 为空时的 round-robin produce
- `BM_BrokerFetchSequential`：broker 层顺序 fetch
- `BM_BrokerHandlerProduceFrame`：Produce frame parse、handler、broker produce 和 response serialize

当前本地样例结果：

```text
Command: ./build/broker_bench --benchmark_min_time=0.01s
Date: 2026-05-24
OS: Darwin 24.1.0 arm64
Compiler: AppleClang 15.0.0

BM_BrokerProduceExplicitPartition/128       10.9 us   91.6037k msg/s  11.1821 MiB/s
BM_BrokerProduceExplicitPartition/256       18.3 us   54.7105k msg/s  13.3571 MiB/s
BM_BrokerProduceExplicitPartition/1024      52.6 us   18.9992k msg/s  18.5539 MiB/s
BM_BrokerProduceExplicitPartition/4096       196 us    5.09338k msg/s 19.896 MiB/s

BM_BrokerProduceKeyHash/128                 11.4 us   87.5125k msg/s  10.6827 MiB/s
BM_BrokerProduceKeyHash/256                 17.6 us   56.8275k msg/s  13.8739 MiB/s
BM_BrokerProduceKeyHash/1024                52.4 us   19.0667k msg/s  18.6198 MiB/s
BM_BrokerProduceKeyHash/4096                 197 us    5.07574k msg/s 19.8271 MiB/s

BM_BrokerProduceRoundRobin/128              11.8 us   84.7229k msg/s  10.3422 MiB/s
BM_BrokerProduceRoundRobin/256              17.9 us   55.8888k msg/s  13.6447 MiB/s
BM_BrokerProduceRoundRobin/1024             46.2 us   21.6509k msg/s  21.1434 MiB/s
BM_BrokerProduceRoundRobin/4096              172 us    5.82599k msg/s 22.7578 MiB/s

BM_BrokerFetchSequential/1000/256        29758 us     33.6044k msg/s   8.2042 MiB/s
BM_BrokerFetchSequential/10000/256      292112 us     34.2334k msg/s   8.35777 MiB/s
BM_BrokerFetchSequential/1000/1024       48407 us     20.6582k msg/s  20.174 MiB/s

BM_BrokerHandlerProduceFrame/128            26.9 us   37.1208k msg/s   4.53134 MiB/s
BM_BrokerHandlerProduceFrame/256            33.5 us   29.8839k msg/s   7.29589 MiB/s
BM_BrokerHandlerProduceFrame/1024           79.3 us   12.6099k msg/s  12.3143 MiB/s
BM_BrokerHandlerProduceFrame/4096            212 us    4.71308k msg/s 18.4105 MiB/s
```

本机运行时 Google Benchmark 打印了 macOS CPU metadata / thread affinity warning。该 warning 只影响 CPU 频率等元信息，不影响 benchmark 主体计时。

### Benchmark 结果解读

这组结果主要体现出以下规律：

1. 三种 produce 路由策略成本接近。

   ```text
   BM_BrokerProduceExplicitPartition/256   18.3 us
   BM_BrokerProduceKeyHash/256             17.6 us
   BM_BrokerProduceRoundRobin/256          17.9 us
   ```

   显式 partition、key hash 和 round-robin 最终都会落到同一个 `Partition::append()` 路径。相对 record 编码、写入文件和锁的成本，路由分支本身很轻。key hash 会多做一次 FNV-1a 计算，但在当前 payload 范围内不是主要开销。

2. payload 越大，单条 produce 延迟越高，但 MiB/s 上升。

   ```text
   BM_BrokerProduceExplicitPartition/128     10.9 us   11.1821 MiB/s
   BM_BrokerProduceExplicitPartition/4096     196 us   19.896 MiB/s
   ```

   这说明 produce 路径里有一部分固定成本，例如 topic/partition 查找、record header、FlatBuffers Message 构造和文件写调用。payload 增大后，单条消息更慢，但固定成本被更多字节摊薄。

3. broker fetch 基本沿用存储层顺序读特征。

   ```text
   BM_BrokerFetchSequential/1000/256       33.6044k msg/s
   BM_BrokerFetchSequential/10000/256      34.2334k msg/s
   ```

   1K 和 10K 条 256-byte 消息的吞吐接近，说明 broker 层只做 topic/partition 定位，主要成本仍在 `Partition::fetch()` 的顺序扫描和 message 解码上。

4. handler frame 路径比直接 broker produce 更贵，尤其是小 payload。

   ```text
   BM_BrokerProduceKeyHash/128             11.4 us
   BM_BrokerHandlerProduceFrame/128        26.9 us
   ```

   `BM_BrokerHandlerProduceFrame` 包含 `Codec::tryParse()`、FlatBuffers verifier、request 字段访问、`Broker::produce()` 和 response 序列化。小 payload 下，协议处理和 response 构造这类固定成本占比更高。

5. Phase 4 当前瓶颈不在路由选择本身。

   从 explicit / key hash / round-robin 三组结果看，路由策略差异远小于 payload 大小和 handler 协议处理带来的差异。后续优化方向更应该放在批量 produce、减少 response 构造成本、批量写入 pipeline 和存储层索引/批读，而不是优先微调 partition 选择分支。

## 做完后面试怎么聊

可以这样讲：

“Phase 4 我加了 broker 路由层，topic 第一次写入时会创建固定数量的 partition。Producer 如果指定 partition 就直接写；如果 partition 是 -1，有 key 就做稳定 hash，没有 key 就 round-robin。Fetch 必须指定 topic partition，从对应的 Partition 对象按 offset 顺序读。协议 handler 只负责验证 FlatBuffers payload、调用 Broker、再序列化 response，所以网络、协议、路由、存储四层边界是清楚的。”
