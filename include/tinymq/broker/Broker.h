#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/storage/Records.h"

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

namespace tinymq::storage {
class Partition;
}

namespace tinymq::broker {

enum class ErrorCode : int32_t {
    kNone = 0,
    kInvalidRequest = 1,
    kInvalidTopic = 2,
    kUnknownTopic = 3,
    kInvalidPartition = 4,
    kStorageError = 5,
    kInvalidGroup = 6,
};

inline int32_t toWireErrorCode(ErrorCode code) {
    return static_cast<int32_t>(code);
}

struct BrokerOptions {
    std::filesystem::path data_dir = "data";
    int32_t default_partitions = 1;
    size_t segment_max_bytes = 64 * 1024 * 1024;
    size_t append_batch_max_records = 64;
    std::chrono::microseconds append_batch_linger = std::chrono::microseconds(0);
};

struct ProduceResult {
    bool success = false;
    ErrorCode error_code = ErrorCode::kNone;
    int32_t partition = -1;
    int64_t offset = -1;
};

struct BrokerFetchResult {
    bool success = false;
    ErrorCode error_code = ErrorCode::kNone;
    int64_t next_offset = 0;
    std::vector<storage::StoredMessage> messages;
};

struct TopicInfo {
    std::string name;
    int32_t partitions = 0;
};

struct MetadataResult {
    bool success = true;
    ErrorCode error_code = ErrorCode::kNone;
    std::vector<TopicInfo> topics;
};

struct OffsetResult {
    bool success = false;
    ErrorCode error_code = ErrorCode::kNone;
    int64_t offset = 0;
};

class Broker : private tinymq::NonCopyable {
public:
    using FetchCallback = std::function<void(BrokerFetchResult)>;

    explicit Broker(BrokerOptions options);
    ~Broker();

    ProduceResult produce(std::string_view topic,
                          int32_t partition,
                          std::string_view key,
                          std::string_view payload);
    BrokerFetchResult fetch(std::string_view topic,
                            int32_t partition,
                            int64_t start_offset,
                            int32_t max_bytes);
    BrokerFetchResult fetchForGroup(std::string_view group,
                                    std::string_view topic,
                                    int32_t partition,
                                    int64_t start_offset,
                                    int32_t max_bytes);
    void fetchOrWait(std::string group,
                     std::string topic,
                     int32_t partition,
                     int64_t start_offset,
                     int32_t max_bytes,
                     int32_t max_wait_ms,
                     FetchCallback callback);
    OffsetResult commitOffset(std::string_view group,
                              std::string_view topic,
                              int32_t partition,
                              int64_t offset);
    OffsetResult fetchOffset(std::string_view group,
                             std::string_view topic,
                             int32_t partition);
    MetadataResult metadata(std::string_view topic_filter = {}) const;

    int32_t defaultPartitionCount() const;

private:
    struct TopicState;
    struct PendingFetch;

    void validateOptions() const;
    TopicState* getOrCreateTopicLocked(std::string_view topic);
    TopicState* findTopicLocked(std::string_view topic);
    const TopicState* findTopicLocked(std::string_view topic) const;
    storage::Partition* findPartitionLocked(std::string_view topic,
                                            int32_t partition,
                                            ErrorCode* error_code);
    const storage::Partition* findPartitionLocked(std::string_view topic,
                                                  int32_t partition,
                                                  ErrorCode* error_code) const;
    int64_t resolveStartOffsetLocked(std::string_view group,
                                     std::string_view topic,
                                     int32_t partition,
                                     int64_t start_offset,
                                     ErrorCode* error_code) const;

    void completeReadyFetches(const std::string& topic, int32_t partition);
    void requeueOrCompleteFetch(PendingFetch pending);
    void timeoutLoop();

    static bool isValidTopicName(std::string_view topic);
    static bool isValidGroupName(std::string_view group);
    static uint64_t hashKey(std::string_view key);
    static int32_t choosePartitionLocked(TopicState* topic,
                                         int32_t requested_partition,
                                         std::string_view key);
    static std::string offsetKey(std::string_view group,
                                 std::string_view topic,
                                 int32_t partition);

    BrokerOptions options_;
    mutable std::mutex mutex_;
    std::condition_variable pending_cv_;
    bool stopping_;
    std::unordered_map<std::string, std::unique_ptr<TopicState>> topics_;
    std::unordered_map<std::string, int64_t> committed_offsets_;
    std::vector<PendingFetch> pending_fetches_;
    std::thread timeout_thread_;
};

}  // namespace tinymq::broker
