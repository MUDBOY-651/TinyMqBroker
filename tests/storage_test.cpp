#include "tinymq/storage/Partition.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace {

class TempDir {
public:
    TempDir() {
        const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
        path_ = std::filesystem::temp_directory_path() /
                ("tinymq_storage_test_" + std::to_string(now));
        std::filesystem::create_directories(path_);
    }

    ~TempDir() {
        std::error_code ignored;
        std::filesystem::remove_all(path_, ignored);
    }

    const std::filesystem::path& path() const {
        return path_;
    }

private:
    std::filesystem::path path_;
};

std::string toString(const std::vector<uint8_t>& bytes) {
    return std::string(bytes.begin(), bytes.end());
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

size_t segmentLimitForOneRecord(const std::string& key, size_t payload_size) {
    tinymq::storage::StoredMessage message;
    message.offset = 123;
    message.timestamp_ms = 456;
    message.key = std::vector<uint8_t>(key.begin(), key.end());
    message.payload = std::vector<uint8_t>(payload_size, 'x');
    return tinymq::storage::LogSegment::serializedRecordSize(message) + 1;
}

TEST(StorageTest, AppendAndFetchRoundTrip) {
    TempDir temp;
    tinymq::storage::Partition partition(makeOptions(temp.path(), 1024 * 1024));

    EXPECT_EQ(partition.firstOffset(), 0);
    EXPECT_EQ(partition.nextOffset(), 0);
    EXPECT_EQ(partition.append("user-1", "created"), 0);
    EXPECT_EQ(partition.append("user-2", "paid"), 1);
    EXPECT_EQ(partition.nextOffset(), 2);

    auto result = partition.fetch(0, 1024);
    ASSERT_EQ(result.messages.size(), 2U);
    EXPECT_EQ(result.next_offset, 2);
    EXPECT_EQ(result.bytes_read,
              tinymq::storage::LogSegment::serializedRecordSize(
                  result.messages[0]) +
                  tinymq::storage::LogSegment::serializedRecordSize(
                      result.messages[1]));
    EXPECT_EQ(result.messages[0].offset, 0);
    EXPECT_EQ(toString(result.messages[0].key), "user-1");
    EXPECT_EQ(toString(result.messages[0].payload), "created");
    EXPECT_EQ(result.messages[1].offset, 1);
    EXPECT_EQ(toString(result.messages[1].key), "user-2");
    EXPECT_EQ(toString(result.messages[1].payload), "paid");
}

TEST(StorageTest, ConcurrentAppendsUseSingleWriterAndKeepOffsetsContiguous) {
    TempDir temp;
    auto options = makeOptions(temp.path(), 1024 * 1024);
    options.append_batch_max_records = 64;
    options.append_batch_linger = std::chrono::microseconds(20000);
    tinymq::storage::Partition partition(options);

    constexpr int kThreads = 8;
    constexpr int kMessagesPerThread = 4;
    constexpr int kTotalMessages = kThreads * kMessagesPerThread;

    std::atomic<bool> start{false};
    std::mutex offsets_mutex;
    std::vector<int64_t> offsets;
    offsets.reserve(kTotalMessages);
    std::vector<std::thread> threads;
    threads.reserve(kThreads);

    for (int thread_id = 0; thread_id < kThreads; ++thread_id) {
        threads.emplace_back([thread_id, &partition, &start, &offsets,
                              &offsets_mutex] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }

            for (int i = 0; i < kMessagesPerThread; ++i) {
                const int64_t offset = partition.append(
                    "k" + std::to_string(thread_id),
                    "payload-" + std::to_string(thread_id) + "-" +
                        std::to_string(i));
                std::lock_guard<std::mutex> lock(offsets_mutex);
                offsets.push_back(offset);
            }
        });
    }

    start.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    std::sort(offsets.begin(), offsets.end());
    ASSERT_EQ(offsets.size(), static_cast<size_t>(kTotalMessages));
    for (int i = 0; i < kTotalMessages; ++i) {
        EXPECT_EQ(offsets[static_cast<size_t>(i)], i);
    }
    EXPECT_EQ(partition.nextOffset(), kTotalMessages);

    auto result = partition.fetch(0, 1024 * 1024);
    ASSERT_EQ(result.messages.size(), static_cast<size_t>(kTotalMessages));
    EXPECT_EQ(result.next_offset, kTotalMessages);

    const auto stats = partition.writerStats();
    EXPECT_EQ(stats.append_records_written, static_cast<size_t>(kTotalMessages));
    EXPECT_GT(stats.append_batches_written, 0U);
    EXPECT_GT(stats.max_append_batch_records, 1U);
}

TEST(StorageTest, SupportsBinaryPayloadBytes) {
    TempDir temp;
    tinymq::storage::Partition partition(makeOptions(temp.path(), 1024 * 1024));

    const std::string key("a\0b", 3);
    const std::string payload("hello\0world", 11);
    EXPECT_EQ(partition.append(key, payload), 0);

    auto result = partition.fetch(0, 1024);
    ASSERT_EQ(result.messages.size(), 1U);
    EXPECT_EQ(result.messages[0].key, std::vector<uint8_t>(key.begin(), key.end()));
    EXPECT_EQ(result.messages[0].payload,
              std::vector<uint8_t>(payload.begin(), payload.end()));
}

TEST(StorageTest, RollsSegmentWhenActiveSegmentWouldExceedLimit) {
    TempDir temp;
    tinymq::storage::Partition partition(makeOptions(temp.path(), 220));

    for (int i = 0; i < 12; ++i) {
        EXPECT_EQ(partition.append("key-" + std::to_string(i), std::string(80, 'x')),
                  i);
    }

    EXPECT_GT(partition.segmentCount(), 1U);
    auto paths = partition.segmentPaths();
    EXPECT_EQ(paths.front().filename().string(), "00000000000000000000.log");

    auto result = partition.fetch(0, 100000);
    ASSERT_EQ(result.messages.size(), 12U);
    for (size_t i = 0; i < result.messages.size(); ++i) {
        EXPECT_EQ(result.messages[i].offset, static_cast<int64_t>(i));
    }
}

TEST(StorageTest, RecoversOffsetsAndMessagesAfterRestart) {
    TempDir temp;
    {
        tinymq::storage::Partition partition(makeOptions(temp.path(), 512));
        EXPECT_EQ(partition.append("k0", "payload-0"), 0);
        EXPECT_EQ(partition.append("k1", "payload-1"), 1);
        EXPECT_EQ(partition.append("k2", "payload-2"), 2);
        partition.flush();
    }

    tinymq::storage::Partition recovered(makeOptions(temp.path(), 512));
    EXPECT_EQ(recovered.firstOffset(), 0);
    EXPECT_EQ(recovered.nextOffset(), 3);

    auto result = recovered.fetch(0, 4096);
    ASSERT_EQ(result.messages.size(), 3U);
    EXPECT_EQ(toString(result.messages[2].payload), "payload-2");
    EXPECT_EQ(recovered.append("k3", "payload-3"), 3);
    EXPECT_EQ(recovered.nextOffset(), 4);
}

TEST(StorageTest, TrimBeforeDeletesWholeOldSegments) {
    TempDir temp;
    tinymq::storage::Partition partition(makeOptions(temp.path(), 220));

    for (int i = 0; i < 20; ++i) {
        EXPECT_EQ(partition.append("k", std::string(80, static_cast<char>('a' + i))),
                  i);
    }
    ASSERT_GT(partition.segmentCount(), 1U);

    const size_t removed = partition.trimBefore(10);
    EXPECT_GT(removed, 0U);
    EXPECT_GT(partition.firstOffset(), 0);

    auto result = partition.fetch(0, 100000);
    ASSERT_FALSE(result.messages.empty());
    EXPECT_EQ(result.messages.front().offset, partition.firstOffset());
    EXPECT_EQ(result.next_offset, partition.nextOffset());
}

TEST(StorageTest, TrimBeforePhysicallyDeletesEverySegmentBeforeOffset) {
    TempDir temp;
    const std::string key = "k";
    const size_t payload_size = 80;
    tinymq::storage::Partition partition(
        makeOptions(temp.path(), segmentLimitForOneRecord(key, payload_size)));

    for (int i = 0; i < 20; ++i) {
        EXPECT_EQ(partition.append(key, std::string(payload_size, 'a')), i);
    }
    ASSERT_EQ(partition.segmentCount(), 20U);

    const auto before_paths = partition.segmentPaths();
    ASSERT_EQ(before_paths.size(), 20U);
    for (const auto& path : before_paths) {
        ASSERT_TRUE(std::filesystem::exists(path));
    }

    const size_t removed = partition.trimBefore(10);

    EXPECT_EQ(removed, 10U);
    EXPECT_EQ(partition.firstOffset(), 10);
    EXPECT_EQ(partition.segmentCount(), 10U);
    for (size_t i = 0; i < 10; ++i) {
        EXPECT_FALSE(std::filesystem::exists(before_paths[i]))
            << before_paths[i];
    }
    for (size_t i = 10; i < before_paths.size(); ++i) {
        EXPECT_TRUE(std::filesystem::exists(before_paths[i]))
            << before_paths[i];
    }

    auto result = partition.fetch(0, 100000);
    ASSERT_EQ(result.messages.size(), 10U);
    EXPECT_EQ(result.messages.front().offset, 10);
    EXPECT_EQ(result.next_offset, 20);
}

TEST(StorageTest, FetchReturnsOneOversizedRecordSoConsumerCanAdvance) {
    TempDir temp;
    tinymq::storage::Partition partition(makeOptions(temp.path(), 1024 * 1024));
    EXPECT_EQ(partition.append("k", std::string(4096, 'x')), 0);

    auto result = partition.fetch(0, 128);
    ASSERT_EQ(result.messages.size(), 1U);
    EXPECT_EQ(result.messages[0].offset, 0);
    EXPECT_EQ(result.next_offset, 1);
    EXPECT_EQ(result.bytes_read,
              tinymq::storage::LogSegment::serializedRecordSize(
                  result.messages[0]));
}

}  // namespace
