# Phase 2 - 二进制协议 + FlatBuffers Codec

## 为什么做这个

TCP 只提供字节流，不保留应用层消息边界。Producer 发送一次请求，Broker 可能分多次 `read()` 到；Producer 连续发送多个请求，Broker 也可能一次 `read()` 全部拿到。因此 Phase 2 先定义稳定的 frame 格式，让网络层能可靠地区分 Produce、Fetch、Metadata 等请求。

FlatBuffers 用作 payload 编码。Broker 后续只需要读取 topic、partition、offset 等路由字段，不需要把 payload 反序列化成一批临时对象；这能减少 parse、malloc 和 copy 的开销。

## 怎么做

Schema 位于：

```text
schema/broker_protocol.fbs
```

CMake 会调用 `flatc` 生成：

```text
build/generated/broker_protocol_generated.h
```

当前线格式：

```text
TCP byte stream:

+--------------------+--------------------+----------------------+
| Total Length       | Message Type       | FlatBuffers payload  |
| 4 bytes, big-endian| 4 bytes, big-endian| N bytes              |
+--------------------+--------------------+----------------------+

Total Length = 4 bytes Message Type + payload bytes
```

Message Type：

```text
1 = ProduceRequest
2 = ProduceResponse
3 = FetchRequest
4 = FetchResponse
5 = MetadataRequest
6 = MetadataResponse
```

核心类：

```text
include/tinymq/protocol/Codec.h
src/protocol/Codec.cpp
```

`Codec::serialize()` 负责给 FlatBufferBuilder 生成的 payload 加上 frame header。

`Codec::tryParse()` 从 `Buffer` 中尝试拆出一帧：

- 数据不足 4 字节：返回 `nullptr`
- header 到了但整帧未到：返回 `nullptr`，不消费 Buffer
- 整帧已到：返回 `ParsedMessage`，并消费当前帧
- 后面还有粘包数据：保留在 Buffer 中，下一次 `tryParse()` 继续解析

注意：`ParsedMessage::payload` 指向 `Buffer` 内部存储，调用方需要在下一次修改 Buffer 前完成使用。

## 验收

```bash
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

当前新增测试：

```text
tests/codec_test.cpp
```

测试代码使用 GoogleTest。

覆盖：

- ProduceRequest encode/decode
- 半包：只有部分 header 时不消费 Buffer
- 半包：payload 未完整到达时等待后续数据
- 粘包：两条完整 frame 连在一起能循环拆出
- 粘包 + 尾部半包：先拆出完整 frame，尾部半包继续留在 Buffer

## Benchmark

Phase 2 的 benchmark 关注协议层 CPU 成本，而不是端到端 p99。新增 benchmark 文件：

```text
benchmarks/codec_bench.cpp
```

它使用 Google Benchmark，覆盖：

- `BM_CodecSerializeProduce`：构造 ProduceRequest 并序列化成 wire frame
- `BM_CodecParseSingleFrame`：单帧 `Codec::tryParse()` 成本
- `BM_CodecParseStickyFrames`：批量粘包 frame 的拆包吞吐
- `BM_FlatBuffersFieldAccess`：从 FlatBuffers payload 读取 topic/partition/key/payload 字段

如果本机安装了 Google Benchmark，CMake 会自动生成 `codec_bench` target：

```bash
cmake -S . -B build
cmake --build build --target codec_bench
./build/codec_bench
```

当前开发环境未安装 Google Benchmark 时，普通构建和单元测试不受影响，CMake 会跳过 `codec_bench` target。

当前本地样例结果：

```text
Command: ./build/codec_bench --benchmark_min_time=0.01s
Date: 2026-05-24
OS: Darwin 24.1.0 arm64
Compiler: AppleClang 15.0.0

BM_CodecSerializeProduce/128            13777 ns
BM_CodecSerializeProduce/256            15582 ns
BM_CodecSerializeProduce/1024           37083 ns
BM_CodecSerializeProduce/4096          106362 ns

BM_CodecParseSingleFrame/128             5962 ns   167.96k frames/s
BM_CodecParseSingleFrame/256             5904 ns   169.324k frames/s
BM_CodecParseSingleFrame/1024            6320 ns   159.083k frames/s
BM_CodecParseSingleFrame/4096           21791 ns   45.9054k frames/s

BM_CodecParseStickyFrames/10/256        17899 ns   559.067k frames/s
BM_CodecParseStickyFrames/100/256      172941 ns   583.381k frames/s
BM_CodecParseStickyFrames/1000/256    1706277 ns   587.458k frames/s
BM_CodecParseStickyFrames/100/1024     560546 ns   178.622k frames/s

BM_FlatBuffersFieldAccess/256            58.1 ns   17.2451M ops/s
BM_FlatBuffersFieldAccess/1024           57.8 ns   17.3402M ops/s
```

这组数据是本地开发机的 microbenchmark 样例，用于观察协议层 CPU 成本，不代表最终 Linux 环境下的性能上限。

### Benchmark 结果解读

这组结果主要体现出以下规律：

1. 序列化成本随 payload 增大而上升。

   ```text
   BM_CodecSerializeProduce/128      13777 ns
   BM_CodecSerializeProduce/256      15582 ns
   BM_CodecSerializeProduce/1024     37083 ns
   BM_CodecSerializeProduce/4096    106362 ns
   ```

   `BM_CodecSerializeProduce` 包含 FlatBufferBuilder 构造、topic/key/payload 写入和 `Codec::serialize()` 加 frame header。payload 越大，构造 vector 和拷贝 payload 的成本越高。这说明 Producer 侧编码成本主要受消息体大小影响。

2. 单帧 parse 比 serialize 便宜。

   ```text
   BM_CodecParseSingleFrame/256       5904 ns
   BM_CodecSerializeProduce/256      15582 ns
   ```

   `Codec::tryParse()` 只需要读取 length、读取 message type、定位 payload，并推进 Buffer 的 read index。它不构造完整业务对象，也不复制 payload，因此明显比序列化更轻。

3. 粘包批量解析吞吐明显更高。

   ```text
   BM_CodecParseSingleFrame/256          169.324k frames/s
   BM_CodecParseStickyFrames/100/256     583.381k frames/s
   BM_CodecParseStickyFrames/1000/256    587.458k frames/s
   ```

   当 Buffer 中已有多条连续 frame 时，循环 `tryParse()` 可以摊薄 Buffer 准备、函数调用和 benchmark 框架的固定开销。这个场景贴近 Producer batch send 后 Broker 一次 `read()` 到多条消息的情况，说明后续 Broker 侧应该保持“一次 read 后循环拆包并批量处理”的路径。

4. FlatBuffers 字段访问非常便宜，并且几乎不随 payload 大小变化。

   ```text
   BM_FlatBuffersFieldAccess/256      58.1 ns
   BM_FlatBuffersFieldAccess/1024     57.8 ns
   ```

   字段访问只是通过 FlatBuffers offset table 读取 topic、partition、key、payload 的指针或元信息，不会完整反序列化 payload。这个结果支持当前设计：Broker 路由侧只访问必要字段，把业务 payload 当 opaque bytes 保存和转发。

总体结论：

```text
serialize 是协议层较重的一侧；
parse 单帧较轻；
批量粘包解析吞吐更好；
FlatBuffers 字段访问成本很低。
```

因此后续优化方向是：

- Producer 侧优先考虑 batch 发送，减少每条消息的固定开销。
- Broker 侧一次 `read()` 后循环 `tryParse()`，尽量批量处理多条 frame。
- 路由侧继续只读取 topic/partition/key 等必要字段，不完整反序列化 payload。

## 做完后面试怎么聊

可以这样讲：

“TCP 是字节流，所以我在 FlatBuffers payload 外面加了一层 8 字节 frame header。前 4 字节是 big-endian total length，后 4 字节是 message type。网络层收到数据后先进入 Buffer，Codec 根据 length 判断当前是否有完整 frame；如果没有完整 frame 就不消费 Buffer，从而支持半包；如果有多条 frame 连在一起，就循环调用 tryParse 支持粘包。FlatBuffers 只负责 payload 内部结构，frame header 负责 TCP 字节流边界。”

如果被问为什么不用 Protobuf：

“Broker 的路由路径只需要读少量字段，不需要构造完整对象。FlatBuffers 可以从 buffer 上按 offset 直接读取字段，避免 parse 和 malloc。Protobuf 更适合 RPC 场景，因为 RPC 通常要完整校验、默认值处理和对象化访问。”
