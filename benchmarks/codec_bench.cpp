#include "tinymq/net/Buffer.h"
#include "tinymq/protocol/Codec.h"

#include "broker_protocol_generated.h"

#include <benchmark/benchmark.h>
#include <flatbuffers/flatbuffers.h>

#include <cstdint>
#include <string>
#include <vector>

namespace {

using tinymq::net::Buffer;
using tinymq::protocol::Codec;
using tinymq::protocol::MessageType;

std::string makePayload(size_t bytes) {
    std::string payload(bytes, '\0');
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>('a' + (i % 26));
    }
    return payload;
}

flatbuffers::FlatBufferBuilder makeProduceRequestBuilder(size_t payload_size) {
    flatbuffers::FlatBufferBuilder builder;
    std::string payload = makePayload(payload_size);
    std::string key = "user-42";

    auto fb_topic = builder.CreateString("orders");
    auto fb_key = builder.CreateVector(
        reinterpret_cast<const uint8_t*>(key.data()), key.size());
    auto fb_payload = builder.CreateVector(
        reinterpret_cast<const uint8_t*>(payload.data()), payload.size());

    auto req = tinymq::protocol::CreateProduceRequest(
        builder, fb_topic, -1, fb_key, fb_payload);
    builder.Finish(req);
    return builder;
}

std::string makeProduceFrame(size_t payload_size) {
    auto builder = makeProduceRequestBuilder(payload_size);
    Buffer output;
    Codec::serialize(&output, tinymq::protocol::toWireType(MessageType::kProduceRequest),
                     builder);
    return std::string(output.peek(), output.readableBytes());
}

void BM_CodecSerializeProduce(benchmark::State& state) {
    const auto payload_size = static_cast<size_t>(state.range(0));

    for (auto _ : state) {
        auto builder = makeProduceRequestBuilder(payload_size);
        Buffer output;
        Codec::serialize(&output,
                         tinymq::protocol::toWireType(MessageType::kProduceRequest),
                         builder);
        benchmark::DoNotOptimize(output.peek());
        benchmark::DoNotOptimize(output.readableBytes());
    }

    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            static_cast<int64_t>(payload_size));
}

void BM_CodecParseSingleFrame(benchmark::State& state) {
    const auto payload_size = static_cast<size_t>(state.range(0));
    const std::string frame = makeProduceFrame(payload_size);

    for (auto _ : state) {
        state.PauseTiming();
        Buffer input;
        input.append(frame);
        state.ResumeTiming();

        auto parsed = Codec::tryParse(&input);
        benchmark::DoNotOptimize(parsed.get());
        benchmark::ClobberMemory();
    }

    state.SetItemsProcessed(state.iterations());
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            static_cast<int64_t>(payload_size));
}

void BM_CodecParseStickyFrames(benchmark::State& state) {
    const auto batch_size = static_cast<int>(state.range(0));
    const auto payload_size = static_cast<size_t>(state.range(1));
    const std::string frame = makeProduceFrame(payload_size);

    std::string sticky;
    sticky.reserve(frame.size() * static_cast<size_t>(batch_size));
    for (int i = 0; i < batch_size; ++i) {
        sticky.append(frame);
    }

    for (auto _ : state) {
        state.PauseTiming();
        Buffer input(sticky.size());
        input.append(sticky);
        state.ResumeTiming();

        int parsed_count = 0;
        while (auto parsed = Codec::tryParse(&input)) {
            benchmark::DoNotOptimize(parsed->payload);
            ++parsed_count;
        }
        benchmark::DoNotOptimize(parsed_count);
        benchmark::ClobberMemory();
    }

    state.SetItemsProcessed(state.iterations() * batch_size);
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            static_cast<int64_t>(batch_size) *
                            static_cast<int64_t>(payload_size));
}

void BM_FlatBuffersFieldAccess(benchmark::State& state) {
    const auto payload_size = static_cast<size_t>(state.range(0));
    const std::string frame = makeProduceFrame(payload_size);
    const auto* payload =
        reinterpret_cast<const uint8_t*>(frame.data() + Codec::kHeaderBytes);
    const auto* req = flatbuffers::GetRoot<tinymq::protocol::ProduceRequest>(payload);

    for (auto _ : state) {
        benchmark::DoNotOptimize(req->topic());
        benchmark::DoNotOptimize(req->partition());
        benchmark::DoNotOptimize(req->key());
        benchmark::DoNotOptimize(req->payload());
    }

    state.SetItemsProcessed(state.iterations());
}

BENCHMARK(BM_CodecSerializeProduce)
    ->Arg(128)
    ->Arg(256)
    ->Arg(1024)
    ->Arg(4096)
    ->Unit(benchmark::kNanosecond);

BENCHMARK(BM_CodecParseSingleFrame)
    ->Arg(128)
    ->Arg(256)
    ->Arg(1024)
    ->Arg(4096)
    ->Unit(benchmark::kNanosecond);

BENCHMARK(BM_CodecParseStickyFrames)
    ->Args({10, 256})
    ->Args({100, 256})
    ->Args({1000, 256})
    ->Args({100, 1024})
    ->Unit(benchmark::kNanosecond);

BENCHMARK(BM_FlatBuffersFieldAccess)
    ->Arg(256)
    ->Arg(1024)
    ->Unit(benchmark::kNanosecond);

}  // namespace
