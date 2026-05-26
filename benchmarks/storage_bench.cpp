#include "tinymq/storage/Partition.h"

#include <benchmark/benchmark.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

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

tinymq::storage::PartitionOptions makeOptions(const std::filesystem::path& dir,
                                              size_t segment_max_bytes) {
    tinymq::storage::PartitionOptions options;
    options.data_dir = dir;
    options.topic = "orders";
    options.partition_id = 0;
    options.segment_max_bytes = segment_max_bytes;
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

void removeAll(const std::filesystem::path& path) {
    std::error_code ignored;
    std::filesystem::remove_all(path, ignored);
}

void populatePartition(tinymq::storage::Partition* partition,
                       int64_t message_count,
                       const std::string& payload) {
    for (int64_t i = 0; i < message_count; ++i) {
        benchmark::DoNotOptimize(partition->append("k", payload));
    }
    partition->flush();
}

void BM_PartitionAppend(benchmark::State& state) {
    const auto payload_size = static_cast<size_t>(state.range(0));
    const std::string payload = makePayload(payload_size);
    const std::filesystem::path dir = makeTempDir("tinymq_append_bench");
    tinymq::storage::Partition partition(makeOptions(dir, 64 * 1024 * 1024));

    for (auto _ : state) {
        benchmark::DoNotOptimize(partition.append("k", payload));
        benchmark::ClobberMemory();
    }

    removeAll(dir);

    state.SetItemsProcessed(state.iterations());
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            static_cast<int64_t>(payload_size));
}

void BM_PartitionAppendWithRoll(benchmark::State& state) {
    const auto payload_size = static_cast<size_t>(state.range(0));
    const std::string payload = makePayload(payload_size);
    const size_t segment_max_bytes = estimateRecordBytes(payload_size) + 1;
    const std::filesystem::path dir = makeTempDir("tinymq_roll_bench");
    tinymq::storage::Partition partition(makeOptions(dir, segment_max_bytes));

    for (auto _ : state) {
        benchmark::DoNotOptimize(partition.append("k", payload));
        benchmark::ClobberMemory();
    }

    removeAll(dir);

    state.SetItemsProcessed(state.iterations());
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            static_cast<int64_t>(payload_size));
}

void BM_PartitionAppendConcurrentProducers(benchmark::State& state) {
    const auto producer_count = static_cast<int>(state.range(0));
    const auto messages_per_producer = static_cast<int>(state.range(1));
    const auto payload_size = static_cast<size_t>(state.range(2));
    const std::string payload = makePayload(payload_size);

    for (auto _ : state) {
        state.PauseTiming();
        const std::filesystem::path dir =
            makeTempDir("tinymq_append_concurrent_bench");
        auto options = makeOptions(dir, 64 * 1024 * 1024);
        options.append_batch_max_records = 128;
        auto partition =
            std::make_unique<tinymq::storage::Partition>(std::move(options));
        std::atomic<bool> start{false};
        std::vector<std::thread> producers;
        producers.reserve(static_cast<size_t>(producer_count));

        for (int producer = 0; producer < producer_count; ++producer) {
            producers.emplace_back([producer, messages_per_producer, &partition,
                                    &payload, &start] {
                while (!start.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                const std::string key = "producer-" + std::to_string(producer);
                for (int i = 0; i < messages_per_producer; ++i) {
                    benchmark::DoNotOptimize(partition->append(key, payload));
                }
            });
        }
        state.ResumeTiming();

        start.store(true, std::memory_order_release);
        for (auto& producer : producers) {
            producer.join();
        }
        benchmark::DoNotOptimize(partition->nextOffset());
        benchmark::ClobberMemory();

        state.PauseTiming();
        partition.reset();
        removeAll(dir);
        state.ResumeTiming();
    }

    const auto messages_per_iteration =
        static_cast<int64_t>(producer_count) *
        static_cast<int64_t>(messages_per_producer);
    state.SetItemsProcessed(state.iterations() * messages_per_iteration);
    state.SetBytesProcessed(state.iterations() * messages_per_iteration *
                            static_cast<int64_t>(payload_size));
}

void BM_PartitionFetchSequential(benchmark::State& state) {
    const auto message_count = static_cast<int64_t>(state.range(0));
    const auto payload_size = static_cast<size_t>(state.range(1));
    const std::string payload = makePayload(payload_size);
    const std::filesystem::path dir = makeTempDir("tinymq_fetch_bench");

    tinymq::storage::Partition partition(makeOptions(dir, 64 * 1024 * 1024));
    populatePartition(&partition, message_count, payload);
    const auto max_bytes =
        static_cast<int32_t>((estimateRecordBytes(payload_size) + 64) *
                             static_cast<size_t>(message_count));

    for (auto _ : state) {
        auto result = partition.fetch(0, max_bytes);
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

void BM_PartitionRecover(benchmark::State& state) {
    const auto message_count = static_cast<int64_t>(state.range(0));
    const auto payload_size = static_cast<size_t>(state.range(1));
    const std::string payload = makePayload(payload_size);
    const std::filesystem::path dir = makeTempDir("tinymq_recover_bench");

    {
        tinymq::storage::Partition partition(makeOptions(dir, 64 * 1024 * 1024));
        populatePartition(&partition, message_count, payload);
    }

    for (auto _ : state) {
        tinymq::storage::Partition recovered(makeOptions(dir, 64 * 1024 * 1024));
        benchmark::DoNotOptimize(recovered.nextOffset());
        benchmark::ClobberMemory();
    }

    removeAll(dir);

    state.SetItemsProcessed(state.iterations() * message_count);
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                            message_count *
                            static_cast<int64_t>(payload_size));
}

BENCHMARK(BM_PartitionAppend)
    ->Arg(128)
    ->Arg(256)
    ->Arg(1024)
    ->Arg(4096)
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_PartitionAppendWithRoll)
    ->Arg(256)
    ->Arg(1024)
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_PartitionAppendConcurrentProducers)
    ->Args({4, 100, 256})
    ->Args({8, 100, 256})
    ->Args({8, 100, 1024})
    ->UseRealTime()
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_PartitionFetchSequential)
    ->Args({1000, 256})
    ->Args({10000, 256})
    ->Args({1000, 1024})
    ->Unit(benchmark::kMicrosecond);

BENCHMARK(BM_PartitionRecover)
    ->Args({1000, 256})
    ->Args({10000, 256})
    ->Unit(benchmark::kMicrosecond);

}  // namespace
