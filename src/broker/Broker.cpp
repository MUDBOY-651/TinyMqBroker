#include "tinymq/broker/Broker.h"

#include "tinymq/storage/LogSegment.h"
#include "tinymq/storage/Partition.h"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace tinymq::broker {

struct Broker::TopicState {
    std::string name;
    std::vector<std::unique_ptr<storage::Partition>> partitions;
    size_t next_unkeyed_partition = 0;
};

Broker::Broker(BrokerOptions options) : options_(std::move(options)) {
    validateOptions();
}

Broker::~Broker() = default;

ProduceResult Broker::produce(std::string_view topic,
                              int32_t partition,
                              std::string_view key,
                              std::string_view payload) {
    ProduceResult result;
    if (!isValidTopicName(topic)) {
        result.error_code = ErrorCode::kInvalidTopic;
        return result;
    }
    if (partition < -1 || partition >= options_.default_partitions) {
        result.error_code = ErrorCode::kInvalidPartition;
        return result;
    }

    storage::Partition* target = nullptr;
    try {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            TopicState* state = getOrCreateTopicLocked(topic);
            const int32_t selected =
                choosePartitionLocked(state, partition, key);
            if (selected < 0) {
                result.error_code = ErrorCode::kInvalidPartition;
                return result;
            }

            result.partition = selected;
            target = state->partitions[static_cast<size_t>(selected)].get();
        }

        result.offset = target->append(key, payload);
        result.success = true;
        result.error_code = ErrorCode::kNone;
    } catch (const std::exception&) {
        result.success = false;
        result.error_code = ErrorCode::kStorageError;
        result.partition = -1;
        result.offset = -1;
    }

    return result;
}

BrokerFetchResult Broker::fetch(std::string_view topic,
                                int32_t partition,
                                int64_t start_offset,
                                int32_t max_bytes) {
    BrokerFetchResult result;
    if (!isValidTopicName(topic)) {
        result.error_code = ErrorCode::kInvalidTopic;
        return result;
    }
    if (partition < 0 || start_offset < 0 || max_bytes < 0) {
        result.error_code = ErrorCode::kInvalidRequest;
        return result;
    }

    storage::Partition* target = nullptr;
    try {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            TopicState* state = findTopicLocked(topic);
            if (state == nullptr) {
                result.error_code = ErrorCode::kUnknownTopic;
                return result;
            }
            if (partition >= static_cast<int32_t>(state->partitions.size())) {
                result.error_code = ErrorCode::kInvalidPartition;
                return result;
            }

            target = state->partitions[static_cast<size_t>(partition)].get();
        }

        storage::FetchResult fetched = target->fetch(start_offset, max_bytes);
        result.messages = std::move(fetched.messages);
        result.next_offset = fetched.next_offset;
        result.success = true;
        result.error_code = ErrorCode::kNone;
    } catch (const std::exception&) {
        result.success = false;
        result.error_code = ErrorCode::kStorageError;
        result.next_offset = 0;
        result.messages.clear();
    }

    return result;
}

MetadataResult Broker::metadata(std::string_view topic_filter) const {
    MetadataResult result;
    if (!topic_filter.empty() && !isValidTopicName(topic_filter)) {
        result.success = false;
        result.error_code = ErrorCode::kInvalidTopic;
        return result;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!topic_filter.empty()) {
        const TopicState* state = findTopicLocked(topic_filter);
        if (state == nullptr) {
            result.success = false;
            result.error_code = ErrorCode::kUnknownTopic;
            return result;
        }
        result.topics.push_back(
            TopicInfo{state->name, static_cast<int32_t>(state->partitions.size())});
        return result;
    }

    result.topics.reserve(topics_.size());
    for (const auto& item : topics_) {
        const TopicState& state = *item.second;
        result.topics.push_back(
            TopicInfo{state.name, static_cast<int32_t>(state.partitions.size())});
    }
    std::sort(result.topics.begin(), result.topics.end(),
              [](const TopicInfo& lhs, const TopicInfo& rhs) {
                  return lhs.name < rhs.name;
              });
    return result;
}

int32_t Broker::defaultPartitionCount() const {
    return options_.default_partitions;
}

void Broker::validateOptions() const {
    if (options_.default_partitions <= 0) {
        throw std::invalid_argument("default partition count must be positive");
    }
    if (options_.segment_max_bytes <= storage::LogSegment::kRecordHeaderBytes) {
        throw std::invalid_argument("segment max bytes is too small");
    }
}

Broker::TopicState* Broker::getOrCreateTopicLocked(std::string_view topic) {
    const std::string topic_name(topic);
    auto it = topics_.find(topic_name);
    if (it != topics_.end()) {
        return it->second.get();
    }

    auto state = std::make_unique<TopicState>();
    state->name = topic_name;
    state->partitions.reserve(static_cast<size_t>(options_.default_partitions));
    for (int32_t id = 0; id < options_.default_partitions; ++id) {
        storage::PartitionOptions partition_options;
        partition_options.data_dir = options_.data_dir;
        partition_options.topic = state->name;
        partition_options.partition_id = id;
        partition_options.segment_max_bytes = options_.segment_max_bytes;
        state->partitions.push_back(
            std::make_unique<storage::Partition>(std::move(partition_options)));
    }

    TopicState* raw = state.get();
    topics_.emplace(raw->name, std::move(state));
    return raw;
}

Broker::TopicState* Broker::findTopicLocked(std::string_view topic) {
    auto it = topics_.find(std::string(topic));
    if (it == topics_.end()) {
        return nullptr;
    }
    return it->second.get();
}

const Broker::TopicState* Broker::findTopicLocked(std::string_view topic) const {
    auto it = topics_.find(std::string(topic));
    if (it == topics_.end()) {
        return nullptr;
    }
    return it->second.get();
}

bool Broker::isValidTopicName(std::string_view topic) {
    return !topic.empty() && topic.find('/') == std::string_view::npos &&
           topic.find('\\') == std::string_view::npos;
}

uint64_t Broker::hashKey(std::string_view key) {
    uint64_t hash = 1469598103934665603ULL;
    for (char ch : key) {
        hash ^= static_cast<uint64_t>(static_cast<unsigned char>(ch));
        hash *= 1099511628211ULL;
    }
    return hash;
}

int32_t Broker::choosePartitionLocked(TopicState* topic,
                                      int32_t requested_partition,
                                      std::string_view key) {
    const auto partition_count = static_cast<int32_t>(topic->partitions.size());
    if (requested_partition >= 0) {
        return requested_partition < partition_count ? requested_partition : -1;
    }
    if (requested_partition != -1) {
        return -1;
    }
    if (!key.empty()) {
        return static_cast<int32_t>(hashKey(key) %
                                    static_cast<uint64_t>(partition_count));
    }

    const int32_t selected =
        static_cast<int32_t>(topic->next_unkeyed_partition);
    topic->next_unkeyed_partition =
        (topic->next_unkeyed_partition + 1) %
        static_cast<size_t>(partition_count);
    return selected;
}

}  // namespace tinymq::broker
