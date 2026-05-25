# Phase 5 - Consumer Group 和长轮询

## 为什么做这个

Phase 4 已经能把 Produce / Fetch / Metadata 请求路由到 topic partition，但 Consumer 还缺两个 MQ 常见能力：

- Consumer Group 需要记录每个 group 在每个 topic partition 上消费到哪里
- Consumer 拉取到末尾时，不应该立刻空转重试，而应该允许 Broker 等一小段时间

Phase 5 的目标是补齐一个基础版 Consumer Group + long polling 闭环：

- 支持 group offset commit / fetch
- `FetchRequest.group` 非空且 `start_offset == -1` 时，从 group committed offset 开始读
- `FetchRequest.max_wait_ms > 0` 且当前没有新消息时，Broker 挂起 fetch
- 新消息到达目标 partition 或等待超时后，Broker 返回 FetchResponse
- broker server 使用 async handler，不阻塞 IO EventLoop

当前 offset 存在内存里，Broker 重启后会丢失。它是 Phase 5 的教学版，后续可以把 group offset 写入内部 compacted topic 或独立 checkpoint 文件。

## 协议扩展

`FetchRequest` 新增：

```text
start_offset: long = -1
group: string
```

语义：

- `group == ""`：必须显式传 `start_offset >= 0`
- `group != "" && start_offset >= 0`：从请求里的 offset 开始读
- `group != "" && start_offset == -1`：从 group committed offset 开始读
- `max_wait_ms <= 0`：普通立即 fetch
- `max_wait_ms > 0`：如果当前无消息，则进入长轮询等待

新增两组请求 / 响应：

```text
OffsetCommitRequest {
  group:string;
  topic:string;
  partition:int;
  offset:long;
}

OffsetCommitResponse {
  success:bool;
  error_code:int = 0;
  offset:long = 0;
}

OffsetFetchRequest {
  group:string;
  topic:string;
  partition:int;
}

OffsetFetchResponse {
  success:bool;
  error_code:int = 0;
  offset:long = 0;
}
```

Message Type 新增：

```text
7  = OffsetCommitRequest
8  = OffsetCommitResponse
9  = OffsetFetchRequest
10 = OffsetFetchResponse
```

错误码新增：

```text
6 = kInvalidGroup
```

## 核心实现

主要改动仍在 broker 层：

```text
include/tinymq/broker/Broker.h
src/broker/Broker.cpp
include/tinymq/broker/BrokerHandler.h
src/broker/BrokerHandler.cpp
```

`Broker` 新增接口：

```cpp
auto committed = broker.commitOffset("workers", "orders", 0, 128);
auto fetched_offset = broker.fetchOffset("workers", "orders", 0);
auto records = broker.fetchForGroup("workers", "orders", 0, -1, 1024 * 1024);

broker.fetchOrWait("workers", "orders", 0, -1, 1024 * 1024, 5000,
                   [](tinymq::broker::BrokerFetchResult result) {
                       // result 会在有消息或超时后返回
                   });
```

内部新增：

- `committed_offsets_`：保存 `(group, topic, partition) -> offset`
- `pending_fetches_`：保存正在等待的 long-poll fetch
- `timeout_thread_`：负责扫描超时的 pending fetch
- `completeReadyFetches()`：produce 成功后唤醒同一 topic partition 上的等待者

## 长轮询路径

普通 fetch：

```text
FetchRequest(max_wait_ms <= 0)
  -> BrokerHandler::handleFetch()
  -> Broker::fetchForGroup()
  -> Partition::fetch()
  -> FetchResponse
```

长轮询 fetch：

```text
FetchRequest(max_wait_ms > 0)
  -> BrokerHandler::handleAsync()
  -> Broker::fetchOrWait()
     -> 如果已有消息：立即回调
     -> 如果无消息：进入 pending_fetches_
  -> Produce 到同一 topic partition
     -> completeReadyFetches()
     -> callback(FetchResponse)
```

超时路径：

```text
pending_fetches_
  -> timeout_thread_
  -> 到 deadline 后再 fetch 一次
  -> 即使仍为空，也返回 success=true、messages=[]、next_offset=当前 offset
```

## 为什么 server 要用 async handler

如果在 `broker_server` 的 TcpServer message callback 里直接 sleep 等待消息，IO EventLoop 会被卡住，同一个 loop 上的其他连接也无法处理读写。

Phase 5 因此新增：

```cpp
bool BrokerHandler::handleAsync(const protocol::ParsedMessage& request,
                                ResponseCallback callback) const;
```

server 收到 fetch long poll 后只登记等待并返回。等消息到达或超时时，callback 再调用 `TcpConnection::send()`。`TcpConnection::send()` 本身支持跨线程调用，会把实际写入排回连接所属 EventLoop。

## 验收

```bash
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

新增 / 扩展测试仍在：

```text
tests/broker_test.cpp
```

覆盖：

- group offset 默认从 0 开始
- commit offset 后可以 fetch 到已提交 offset
- `fetchForGroup(group, ..., start_offset=-1)` 从 committed offset 读取
- long poll 在新消息到达后返回
- long poll 超时后返回空 messages 和当前 next_offset
- OffsetCommit / OffsetFetch frame 往返
- async Fetch frame 在 produce 后完成

## Benchmark

Phase 5 的 benchmark 复用 `benchmarks/broker_bench.cpp`，新增 Consumer Group 和长轮询相关 case。可以只跑 Phase 5 相关项：

```bash
cmake --build build --target broker_bench
./build/broker_bench --benchmark_filter='BrokerOffset|BrokerFetchForGroup|BrokerHandlerOffset|BrokerLongPoll' --benchmark_min_time=0.01s
```

覆盖：

- `BM_BrokerOffsetCommit`：内存版 group offset commit
- `BM_BrokerOffsetFetch`：内存版 group offset fetch
- `BM_BrokerFetchForGroupCommittedOffset`：从 committed offset 开始顺序 fetch
- `BM_BrokerHandlerOffsetCommitFrame`：OffsetCommit frame parse、handler、response serialize
- `BM_BrokerLongPollWakeByProduce`：fetch 进入 pending 后，被 produce 唤醒并 callback

当前本地样例结果：

```text
Command: ./build/broker_bench --benchmark_filter='BrokerOffset|BrokerFetchForGroup|BrokerHandlerOffset|BrokerLongPoll' --benchmark_min_time=0.01s
Date: 2026-05-26
OS: Darwin 24.1.0 arm64
Compiler: AppleClang 15.0.0

BM_BrokerOffsetCommit                              0.608 us   1.6458M ops/s
BM_BrokerOffsetFetch                               0.591 us   1.69064M ops/s

BM_BrokerFetchForGroupCommittedOffset/1000/256   30268 us    33.0382k msg/s   8.06596 MiB/s
BM_BrokerFetchForGroupCommittedOffset/10000/256 281355 us    35.5423k msg/s   8.67732 MiB/s
BM_BrokerFetchForGroupCommittedOffset/1000/1024  50862 us    19.661k msg/s   19.2002 MiB/s

BM_BrokerHandlerOffsetCommitFrame                  14.9 us   67.043k ops/s

BM_BrokerLongPollWakeByProduce/128                 47.7 us   20.9617k msg/s   2.5588 MiB/s
BM_BrokerLongPollWakeByProduce/256                 53.1 us   18.8281k msg/s   4.59672 MiB/s
BM_BrokerLongPollWakeByProduce/1024                 109 us    9.20245k msg/s  8.98677 MiB/s
```

本机运行时 Google Benchmark 打印了 macOS CPU metadata / thread affinity warning。该 warning 只影响 CPU 频率等元信息，不影响 benchmark 主体计时。

### Benchmark 结果解读

这组结果主要体现出以下规律：

1. 内存版 offset commit / fetch 很轻。

   ```text
   BM_BrokerOffsetCommit   0.608 us
   BM_BrokerOffsetFetch    0.591 us
   ```

   当前 offset 只写进 `std::unordered_map`，没有磁盘 fsync、复制或 quorum，因此它是亚微秒级。这个结果说明 Phase 5 当前的 group offset 管理本身不是瓶颈；但它也提醒我们，后续一旦把 offset 持久化，这组数字会显著变化。

2. group fetch 和普通 broker fetch 的吞吐基本同量级。

   ```text
   BM_BrokerFetchForGroupCommittedOffset/1000/256    33.0382k msg/s
   BM_BrokerFetchForGroupCommittedOffset/10000/256   35.5423k msg/s
   ```

   group fetch 相比普通 fetch 只多了一次 committed offset lookup，主要成本仍然在 `Partition::fetch()` 的顺序读取和 message 解码上。1K 和 10K 条 256-byte 消息吞吐接近，也说明 broker 层的 group offset 解析不是主要成本来源。

3. OffsetCommit frame 比直接 commit 贵很多。

   ```text
   BM_BrokerOffsetCommit               0.608 us
   BM_BrokerHandlerOffsetCommitFrame   14.9 us
   ```

   frame 路径包含 `Codec::tryParse()`、FlatBuffers verifier、字段访问、broker 调用和 response 序列化。也就是说，协议处理和 response 构造的固定成本远高于当前内存 map 写入本身。

4. long poll wake 路径明显比普通 produce 更重。

   ```text
   BM_BrokerLongPollWakeByProduce/128   47.7 us
   ```

   这个 case 包含 pending fetch 登记、produce append、`completeReadyFetches()` 查找等待者、再次 fetch、callback，以及 benchmark 里的条件变量同步。它测的是“有等待者时被新消息唤醒”的完整成本，不是单纯 append 成本。

5. payload 变大时 long poll wake 延迟上升，但 MiB/s 上升。

   ```text
   BM_BrokerLongPollWakeByProduce/128    47.7 us   2.5588 MiB/s
   BM_BrokerLongPollWakeByProduce/1024    109 us   8.98677 MiB/s
   ```

   和 produce / fetch 路径一样，长轮询唤醒路径也有固定控制流成本。payload 增大后单次耗时更高，但固定成本被更多字节摊薄。

6. 这组 benchmark 不测 timeout 等待时长。

   timeout case 的 wall time 主要由 `max_wait_ms` 配置决定，拿来做 microbenchmark 意义不大。当前 benchmark 选择测“被 produce 唤醒”的路径，更能反映 pending 队列、唤醒和回调机制本身的成本。

## 当前限制

- group offset 只在内存中保存，重启后丢失
- 没有 group membership、rebalance、generation id 或 member id
- 没有 offset commit 过期清理
- pending fetch 保存在单进程内存中，不支持跨 Broker
- 长轮询 timeout 由一个后台线程管理，后续可以演进到 EventLoop timer 或 timerfd/kqueue timer

## 做完后面试怎么聊

可以这样讲：

“Phase 5 我先做了 Consumer Group 的 offset 管理和基础长轮询。FetchRequest 可以带 group；当 start_offset 是 -1 时，Broker 会从该 group 已提交的 offset 开始读取。Consumer 消费后用 OffsetCommitRequest 提交 next_offset。长轮询没有在 IO 线程里 sleep，而是把空 fetch 放到 pending 队列里，produce 成功或超时线程触发回调，最后通过 TcpConnection::send 回到网络层。”
