#include "tinymq/broker/Broker.h"
#include "tinymq/broker/BrokerHandler.h"
#include "tinymq/net/Buffer.h"
#include "tinymq/protocol/Codec.h"
#include "tinymq/storage/LogSegment.h"

#include "broker_protocol_generated.h"

#include <benchmark/benchmark.h>
#include <flatbuffers/flatbuffers.h>

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <string>
#include <vector>

namespace {

using tinymq::broker::Broker;
using tinymq::broker::BrokerHandler;
using tinymq::broker::BrokerOptions;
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

std::filesystem::path makeTempDir(const char* prefix) {
    const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    std::filesystem::path path =
        std::filesystem::temp_directory_path() /
        (std::string(prefix) + "_" + std::to_string(now));
    std::filesystem::create_directories(path);
    return path;
}

void removeAll(const std::filesystem::path& path) {
    std::error_code ignored;
    std::filesystem::remove_all(path, ignored);
}

BrokerOptions makeBrokerOptions(const std::filesystem::path& dir,
                                int32_t partitions) {
    BrokerOptions options;
    options.data_dir = dir;
    options.default_partitions = partitions;
    options.segment_max_bytes = 64 * 1024 * 1024;
    return options;
}

size_t estimateRecordBytes(size_t payload_size) {
    tinymq::storage::StoredMessage message;
    message.offset = 123;
    message.timestamp_ms = 456;
    message.key = {'k'};
    message.payload = std::vector<uint8_t>(payload_size, 'x');
    return tinymq::storage::LogSegment::serializedRecordSize(message);
}

void populateBroker(Broker* broker,
                    int64_t message_count,
                    const std::string& payload) {
    for (int64_t i = 0; i < message_count; ++i) {
        benchmark::DoNotOptimize(broker->produce("orders", 0, "k", payload));
    }
}

std::string makeProduceFrame(size_t payload_size) {
    flatbuffers::FlatBufferBuilder builder;
    std::string payload = makePayload(payload_size);
    std::string key = "user-42";

    auto fb_topic = builder.CreateString("orders");
    auto fb_key = builder.CreateVector(
        reinterpret_cast<const uint8_t*>(key.data()), key.size());
    auto fb_payload = builder.CreateVector(
        reinterpret_cast<const uint8_t*>(payload.data()), payload.size());
    auto request = tinymq::protocol::CreateProduceRequest(
        builder, fb_topic, -1, fb_key, fb_payload);
    builder.Finish(request);

    Buffer output;
    Codec::serialize(&output, tinymq::protocol::toWireType(
                                  MessageType::kProduceRequest),
                     builder);
    return std::string(output.peek(), output.readableBytes());
}

std::string makeOffsetCommitFrame(int64_t offset) {
    flatbuffers::FlatBufferBuilder builder;
    auto fb_group = builder.CreateString("workers");
    auto fb_topic = builder.CreateString("orders");
    auto request = tinymq::protocol::CreateOffsetCommitRequest(
        builder, fb_group, fb_topic, 0, offset);
    builder.Finish(request);

    Buffer output;
    Codec::serialize(&output, tinymq::protocol::toWireType(
                                  MessageType::kOffsetCommitRequest),
                     builder);
    return std::string(output.peek(), output.readableBytes());
}

void BM_BrokerProduceExplicitPartition(benchmark::State& state) {
    const auto payload_size = static_cast<size_t>(state.range(0));
    const std::string payload = makePayload(payload_size);
    const std::filesystem::path dir =
        makeTempDir("tinymq_broker_explicit_bench");
    Broker broker(makeBrokerOptions(dir, 8));

    for (auto _ : state) {
        auto result = broker.produce("orders", 0, "k", payload);
        benchmark::DoNotOptimize(result.offset);
        benchmark::ClobberMemory();
    }

    removeAll(dir);

    state.SetItemsProcessed(state.iterations());
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            static_cast<int64_t>(payload_size));
}

void BM_BrokerProduceKeyHash(benchmark::State& state) {
    const auto payload_size = static_cast<size_t>(state.range(0));
    const std::string payload = makePayload(payload_size);
    const std::filesystem::path dir =
        makeTempDir("tinymq_broker_key_hash_bench");
    Broker broker(makeBrokerOptions(dir, 8));

    for (auto _ : state) {
        auto result = broker.produce("orders", -1, "user-42", payload);
        benchmark::DoNotOptimize(result.partition);
        benchmark::DoNotOptimize(result.offset);
        benchmark::ClobberMemory();
    }

    removeAll(dir);

    state.SetItemsProcessed(state.iterations());
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            static_cast<int64_t>(payload_size));
}

void BM_BrokerProduceRoundRobin(benchmark::State& state) {
    const auto payload_size = static_cast<size_t>(state.range(0));
    const std::string payload = makePayload(payload_size);
    const std::filesystem::path dir =
        makeTempDir("tinymq_broker_round_robin_bench");
    Broker broker(makeBrokerOptions(dir, 8));

    for (auto _ : state) {
        auto result = broker.produce("orders", -1, "", payload);
        benchmark::DoNotOptimize(result.partition);
        benchmark::DoNotOptimize(result.offset);
        benchmark::ClobberMemory();
    }

    removeAll(dir);

    state.SetItemsProcessed(state.iterations());
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            static_cast<int64_t>(payload_size));
}

void BM_BrokerFetchSequential(benchmark::State& state) {
    const auto message_count = static_cast<int64_t>(state.range(0));
    const auto payload_size = static_cast<size_t>(state.range(1));
    const std::string payload = makePayload(payload_size);
    const std::filesystem::path dir =
        makeTempDir("tinymq_broker_fetch_bench");
    Broker broker(makeBrokerOptions(dir, 4));
    populateBroker(&broker, message_count, payload);

    const auto max_bytes =
        static_cast<int32_t>((estimateRecordBytes(payload_size) + 64) *
                             static_cast<size_t>(message_count));

    for (auto _ : state) {
        auto result = broker.fetch("orders", 0, 0, max_bytes);
        benchmark::DoNotOptimize(result.messages.data());
        benchmark::DoNotOptimize(result.next_offset);
        benchmark::ClobberMemory();
    }

    removeAll(dir);

    state.SetItemsProcessed(state.iterations() * message_count);
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            message_count *
                            static_cast<int64_t>(payload_size));
}

void BM_BrokerHandlerProduceFrame(benchmark::State& state) {
    const auto payload_size = static_cast<size_t>(state.range(0));
    const std::string frame = makeProduceFrame(payload_size);
    const std::filesystem::path dir =
        makeTempDir("tinymq_broker_handler_bench");
    Broker broker(makeBrokerOptions(dir, 8));
    BrokerHandler handler(&broker);

    for (auto _ : state) {
        state.PauseTiming();
        Buffer input(frame.size());
        input.append(frame);
        state.ResumeTiming();

        auto request = Codec::tryParse(&input);
        Buffer output;
        const bool handled = handler.handle(*request, &output);
        int handled_value = handled ? 1 : 0;
        benchmark::DoNotOptimize(handled_value);
        benchmark::DoNotOptimize(output.peek());
        benchmark::DoNotOptimize(output.readableBytes());
        benchmark::ClobberMemory();
    }

    removeAll(dir);

    state.SetItemsProcessed(state.iterations());
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            static_cast<int64_t>(payload_size));
}

void BM_BrokerOffsetCommit(benchmark::State& state) {
    const std::filesystem::path dir =
        makeTempDir("tinymq_broker_offset_commit_bench");
    Broker broker(makeBrokerOptions(dir, 4));
    benchmark::DoNotOptimize(broker.produce("orders", 0, "k", "payload"));

    for (auto _ : state) {
        auto result = broker.commitOffset("workers", "orders", 0, 1);
        benchmark::DoNotOptimize(result.offset);
        benchmark::ClobberMemory();
    }

    removeAll(dir);
    state.SetItemsProcessed(state.iterations());
}

void BM_BrokerOffsetFetch(benchmark::State& state) {
    const std::filesystem::path dir =
        makeTempDir("tinymq_broker_offset_fetch_bench");
    Broker broker(makeBrokerOptions(dir, 4));
    benchmark::DoNotOptimize(broker.produce("orders", 0, "k", "payload"));
    benchmark::DoNotOptimize(broker.commitOffset("workers", "orders", 0, 1));

    for (auto _ : state) {
        auto result = broker.fetchOffset("workers", "orders", 0);
        benchmark::DoNotOptimize(result.offset);
        benchmark::ClobberMemory();
    }

    removeAll(dir);
    state.SetItemsProcessed(state.iterations());
}

void BM_BrokerFetchForGroupCommittedOffset(benchmark::State& state) {
    const auto message_count = static_cast<int64_t>(state.range(0));
    const auto payload_size = static_cast<size_t>(state.range(1));
    const std::string payload = makePayload(payload_size);
    const std::filesystem::path dir =
        makeTempDir("tinymq_broker_group_fetch_bench");
    Broker broker(makeBrokerOptions(dir, 4));
    populateBroker(&broker, message_count, payload);
    benchmark::DoNotOptimize(broker.commitOffset("workers", "orders", 0, 0));

    const auto max_bytes =
        static_cast<int32_t>((estimateRecordBytes(payload_size) + 64) *
                             static_cast<size_t>(message_count));

    for (auto _ : state) {
        auto result = broker.fetchForGroup("workers", "orders", 0, -1, max_bytes);
        benchmark::DoNotOptimize(result.messages.data());
        benchmark::DoNotOptimize(result.next_offset);
        benchmark::ClobberMemory();
    }

    removeAll(dir);

    state.SetItemsProcessed(state.iterations() * message_count);
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            message_count *
                            static_cast<int64_t>(payload_size));
}

void BM_BrokerHandlerOffsetCommitFrame(benchmark::State& state) {
    const std::string frame = makeOffsetCommitFrame(1);
    const std::filesystem::path dir =
        makeTempDir("tinymq_broker_handler_commit_bench");
    Broker broker(makeBrokerOptions(dir, 4));
    BrokerHandler handler(&broker);
    benchmark::DoNotOptimize(broker.produce("orders", 0, "k", "payload"));

    for (auto _ : state) {
        state.PauseTiming();
        Buffer input(frame.size());
        input.append(frame);
        state.ResumeTiming();

        auto request = Codec::tryParse(&input);
        Buffer output;
        const bool handled = handler.handle(*request, &output);
        int handled_value = handled ? 1 : 0;
        benchmark::DoNotOptimize(handled_value);
        benchmark::DoNotOptimize(output.peek());
        benchmark::DoNotOptimize(output.readableBytes());
        benchmark::ClobberMemory();
    }

    removeAll(dir);
    state.SetItemsProcessed(state.iterations());
}

void BM_BrokerLongPollWakeByProduce(benchmark::State& state) {
    const auto payload_size = static_cast<size_t>(state.range(0));
    const std::string payload = makePayload(payload_size);
    const std::filesystem::path dir =
        makeTempDir("tinymq_broker_long_poll_wake_bench");
    Broker broker(makeBrokerOptions(dir, 1));
    auto seed = broker.produce("orders", 0, "k", payload);

    int64_t next_offset = seed.offset + 1;
    for (auto _ : state) {
        std::mutex mutex;
        std::condition_variable cv;
        bool done = false;
        tinymq::broker::BrokerFetchResult fetched;

        broker.fetchOrWait(
            "", "orders", 0, next_offset, 1024 * 1024, 1000,
            [&](tinymq::broker::BrokerFetchResult result) {
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    fetched = std::move(result);
                    done = true;
                }
                cv.notify_one();
            });

        auto produced = broker.produce("orders", 0, "k", payload);
        benchmark::DoNotOptimize(produced.offset);

        {
            std::unique_lock<std::mutex> lock(mutex);
            cv.wait(lock, [&done] { return done; });
        }

        benchmark::DoNotOptimize(fetched.messages.data());
        benchmark::DoNotOptimize(fetched.next_offset);
        benchmark::ClobberMemory();
        next_offset = fetched.next_offset;
    }

    removeAll(dir);

    state.SetItemsProcessed(state.iterations());
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            static_cast<int64_t>(payload_size));
}

BENCHMARK(BM_BrokerProduceExplicitPartition)
    ->Arg(128)
    ->Arg(256)
    ->Arg(1024)
    ->Arg(4096)
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_BrokerProduceKeyHash)
    ->Arg(128)
    ->Arg(256)
    ->Arg(1024)
    ->Arg(4096)
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_BrokerProduceRoundRobin)
    ->Arg(128)
    ->Arg(256)
    ->Arg(1024)
    ->Arg(4096)
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_BrokerFetchSequential)
    ->Args({1000, 256})
    ->Args({10000, 256})
    ->Args({1000, 1024})
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_BrokerHandlerProduceFrame)
    ->Arg(128)
    ->Arg(256)
    ->Arg(1024)
    ->Arg(4096)
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_BrokerOffsetCommit)
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_BrokerOffsetFetch)
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_BrokerFetchForGroupCommittedOffset)
    ->Args({1000, 256})
    ->Args({10000, 256})
    ->Args({1000, 1024})
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_BrokerHandlerOffsetCommitFrame)
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_BrokerLongPollWakeByProduce)
    ->Arg(128)
    ->Arg(256)
    ->Arg(1024)
    ->Unit(benchmark::kMicrosecond);

}  // namespace
