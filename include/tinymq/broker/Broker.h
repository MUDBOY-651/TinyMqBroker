#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/storage/Records.h"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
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
};

inline int32_t toWireErrorCode(ErrorCode code) {
    return static_cast<int32_t>(code);
}

struct BrokerOptions {
    std::filesystem::path data_dir = "data";
    int32_t default_partitions = 1;
    size_t segment_max_bytes = 64 * 1024 * 1024;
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

class Broker : private tinymq::NonCopyable {
public:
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
    MetadataResult metadata(std::string_view topic_filter = {}) const;

    int32_t defaultPartitionCount() const;

private:
    struct TopicState;

    void validateOptions() const;
    TopicState* getOrCreateTopicLocked(std::string_view topic);
    TopicState* findTopicLocked(std::string_view topic);
    const TopicState* findTopicLocked(std::string_view topic) const;

    static bool isValidTopicName(std::string_view topic);
    static uint64_t hashKey(std::string_view key);
    static int32_t choosePartitionLocked(TopicState* topic,
                                         int32_t requested_partition,
                                         std::string_view key);

    BrokerOptions options_;
    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::unique_ptr<TopicState>> topics_;
};

}  // namespace tinymq::broker
