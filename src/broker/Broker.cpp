#include "tinymq/broker/Broker.h"

#include "tinymq/storage/LogSegment.h"
#include "tinymq/storage/Partition.h"

#include <algorithm>
#include <chrono>
#include <stdexcept>
#include <utility>

namespace tinymq::broker {
namespace {

constexpr int64_t kUseCommittedOffset = -1;

}  // namespace

struct Broker::TopicState {
    std::string name;
    std::vector<std::unique_ptr<storage::Partition>> partitions;
    size_t next_unkeyed_partition = 0;
};

struct Broker::PendingFetch {
    std::string group;
    std::string topic;
    int32_t partition = -1;
    int64_t start_offset = 0;
    int32_t max_bytes = 0;
    std::chrono::steady_clock::time_point deadline;
    FetchCallback callback;
};

Broker::Broker(BrokerOptions options)
    : options_(std::move(options)), stopping_(false) {
    validateOptions();
    timeout_thread_ = std::thread([this] { timeoutLoop(); });
}

Broker::~Broker() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
        pending_fetches_.clear();
    }
    pending_cv_.notify_all();
    if (timeout_thread_.joinable()) {
        timeout_thread_.join();
    }
}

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

    if (result.success) {
        completeReadyFetches(std::string(topic), result.partition);
    }

    return result;
}

BrokerFetchResult Broker::fetch(std::string_view topic,
                                int32_t partition,
                                int64_t start_offset,
                                int32_t max_bytes) {
    return fetchForGroup({}, topic, partition, start_offset, max_bytes);
}

BrokerFetchResult Broker::fetchForGroup(std::string_view group,
                                        std::string_view topic,
                                        int32_t partition,
                                        int64_t start_offset,
                                        int32_t max_bytes) {
    BrokerFetchResult result;
    if (!isValidTopicName(topic)) {
        result.error_code = ErrorCode::kInvalidTopic;
        return result;
    }
    if (!group.empty() && !isValidGroupName(group)) {
        result.error_code = ErrorCode::kInvalidGroup;
        return result;
    }
    if (partition < 0 || max_bytes < 0 ||
        (group.empty() && start_offset < 0) ||
        (!group.empty() && start_offset < kUseCommittedOffset)) {
        result.error_code = ErrorCode::kInvalidRequest;
        return result;
    }

    storage::Partition* target = nullptr;
    try {
        int64_t resolved_start_offset = start_offset;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ErrorCode error_code = ErrorCode::kNone;
            target = findPartitionLocked(topic, partition, &error_code);
            if (target == nullptr) {
                result.error_code = error_code;
                return result;
            }

            resolved_start_offset = resolveStartOffsetLocked(
                group, topic, partition, start_offset, &error_code);
            if (error_code != ErrorCode::kNone) {
                result.error_code = error_code;
                return result;
            }
        }

        storage::FetchResult fetched = target->fetch(resolved_start_offset, max_bytes);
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

void Broker::fetchOrWait(std::string group,
                         std::string topic,
                         int32_t partition,
                         int64_t start_offset,
                         int32_t max_bytes,
                         int32_t max_wait_ms,
                         FetchCallback callback) {
    BrokerFetchResult immediate =
        fetchForGroup(group, topic, partition, start_offset, max_bytes);
    if (!immediate.success || !immediate.messages.empty() || max_wait_ms <= 0) {
        callback(std::move(immediate));
        return;
    }

    PendingFetch pending;
    pending.group = std::move(group);
    pending.topic = std::move(topic);
    pending.partition = partition;
    pending.start_offset = immediate.next_offset;
    pending.max_bytes = max_bytes;
    pending.deadline = std::chrono::steady_clock::now() +
                       std::chrono::milliseconds(max_wait_ms);
    pending.callback = std::move(callback);

    bool stopped = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) {
            stopped = true;
        } else {
            pending_fetches_.push_back(std::move(pending));
        }
    }
    if (stopped) {
        BrokerFetchResult stopped_result;
        stopped_result.error_code = ErrorCode::kStorageError;
        pending.callback(std::move(stopped_result));
        return;
    }
    pending_cv_.notify_all();
}

OffsetResult Broker::commitOffset(std::string_view group,
                                  std::string_view topic,
                                  int32_t partition,
                                  int64_t offset) {
    OffsetResult result;
    if (!isValidGroupName(group)) {
        result.error_code = ErrorCode::kInvalidGroup;
        return result;
    }
    if (!isValidTopicName(topic)) {
        result.error_code = ErrorCode::kInvalidTopic;
        return result;
    }
    if (partition < 0 || offset < 0) {
        result.error_code = ErrorCode::kInvalidRequest;
        return result;
    }

    const storage::Partition* target = nullptr;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ErrorCode error_code = ErrorCode::kNone;
        target = findPartitionLocked(topic, partition, &error_code);
        if (target == nullptr) {
            result.error_code = error_code;
            return result;
        }
    }

    if (offset > target->nextOffset()) {
        result.error_code = ErrorCode::kInvalidRequest;
        return result;
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        committed_offsets_[offsetKey(group, topic, partition)] = offset;
    }

    result.success = true;
    result.error_code = ErrorCode::kNone;
    result.offset = offset;
    return result;
}

OffsetResult Broker::fetchOffset(std::string_view group,
                                 std::string_view topic,
                                 int32_t partition) {
    OffsetResult result;
    if (!isValidGroupName(group)) {
        result.error_code = ErrorCode::kInvalidGroup;
        return result;
    }
    if (!isValidTopicName(topic)) {
        result.error_code = ErrorCode::kInvalidTopic;
        return result;
    }
    if (partition < 0) {
        result.error_code = ErrorCode::kInvalidRequest;
        return result;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    ErrorCode error_code = ErrorCode::kNone;
    if (findPartitionLocked(topic, partition, &error_code) == nullptr) {
        result.error_code = error_code;
        return result;
    }

    auto it = committed_offsets_.find(offsetKey(group, topic, partition));
    result.success = true;
    result.error_code = ErrorCode::kNone;
    result.offset = it == committed_offsets_.end() ? 0 : it->second;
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
    if (options_.append_batch_max_records == 0) {
        throw std::invalid_argument("append batch max records must be positive");
    }
    if (options_.append_batch_linger.count() < 0) {
        throw std::invalid_argument("append batch linger must be non-negative");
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
        partition_options.append_batch_max_records =
            options_.append_batch_max_records;
        partition_options.append_batch_linger = options_.append_batch_linger;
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

storage::Partition* Broker::findPartitionLocked(std::string_view topic,
                                                int32_t partition,
                                                ErrorCode* error_code) {
    TopicState* state = findTopicLocked(topic);
    if (state == nullptr) {
        *error_code = ErrorCode::kUnknownTopic;
        return nullptr;
    }
    if (partition < 0 ||
        partition >= static_cast<int32_t>(state->partitions.size())) {
        *error_code = ErrorCode::kInvalidPartition;
        return nullptr;
    }

    *error_code = ErrorCode::kNone;
    return state->partitions[static_cast<size_t>(partition)].get();
}

const storage::Partition* Broker::findPartitionLocked(
    std::string_view topic,
    int32_t partition,
    ErrorCode* error_code) const {
    const TopicState* state = findTopicLocked(topic);
    if (state == nullptr) {
        *error_code = ErrorCode::kUnknownTopic;
        return nullptr;
    }
    if (partition < 0 ||
        partition >= static_cast<int32_t>(state->partitions.size())) {
        *error_code = ErrorCode::kInvalidPartition;
        return nullptr;
    }

    *error_code = ErrorCode::kNone;
    return state->partitions[static_cast<size_t>(partition)].get();
}

int64_t Broker::resolveStartOffsetLocked(std::string_view group,
                                         std::string_view topic,
                                         int32_t partition,
                                         int64_t start_offset,
                                         ErrorCode* error_code) const {
    *error_code = ErrorCode::kNone;
    if (group.empty() || start_offset >= 0) {
        return start_offset;
    }

    auto it = committed_offsets_.find(offsetKey(group, topic, partition));
    return it == committed_offsets_.end() ? 0 : it->second;
}

void Broker::completeReadyFetches(const std::string& topic, int32_t partition) {
    std::vector<PendingFetch> ready;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = pending_fetches_.begin();
        while (it != pending_fetches_.end()) {
            if (it->topic == topic && it->partition == partition) {
                ready.push_back(std::move(*it));
                it = pending_fetches_.erase(it);
            } else {
                ++it;
            }
        }
    }

    for (auto& pending : ready) {
        requeueOrCompleteFetch(std::move(pending));
    }
}

void Broker::requeueOrCompleteFetch(PendingFetch pending) {
    BrokerFetchResult result =
        fetchForGroup(pending.group, pending.topic, pending.partition,
                      pending.start_offset, pending.max_bytes);
    const bool deadline_reached =
        std::chrono::steady_clock::now() >= pending.deadline;
    if (!result.success || !result.messages.empty() || deadline_reached) {
        pending.callback(std::move(result));
        return;
    }

    bool stopped = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) {
            stopped = true;
        } else {
            pending_fetches_.push_back(std::move(pending));
        }
    }
    if (stopped) {
        BrokerFetchResult stopped_result;
        stopped_result.error_code = ErrorCode::kStorageError;
        pending.callback(std::move(stopped_result));
        return;
    }
    pending_cv_.notify_all();
}

void Broker::timeoutLoop() {
    while (true) {
        std::vector<PendingFetch> expired;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            if (pending_fetches_.empty() && !stopping_) {
                pending_cv_.wait(lock, [this] {
                    return stopping_ || !pending_fetches_.empty();
                });
            }
            if (stopping_) {
                return;
            }

            auto next_deadline = pending_fetches_.front().deadline;
            for (const auto& pending : pending_fetches_) {
                next_deadline = std::min(next_deadline, pending.deadline);
            }

            pending_cv_.wait_until(lock, next_deadline);
            if (stopping_) {
                return;
            }

            const auto now = std::chrono::steady_clock::now();
            auto it = pending_fetches_.begin();
            while (it != pending_fetches_.end()) {
                if (it->deadline <= now) {
                    expired.push_back(std::move(*it));
                    it = pending_fetches_.erase(it);
                } else {
                    ++it;
                }
            }
        }

        for (auto& pending : expired) {
            BrokerFetchResult result =
                fetchForGroup(pending.group, pending.topic, pending.partition,
                              pending.start_offset, pending.max_bytes);
            pending.callback(std::move(result));
        }
    }
}

bool Broker::isValidTopicName(std::string_view topic) {
    return !topic.empty() && topic.find('/') == std::string_view::npos &&
           topic.find('\\') == std::string_view::npos;
}

bool Broker::isValidGroupName(std::string_view group) {
    return !group.empty() && group.find('/') == std::string_view::npos &&
           group.find('\\') == std::string_view::npos;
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

std::string Broker::offsetKey(std::string_view group,
                              std::string_view topic,
                              int32_t partition) {
    std::string key(group);
    key.push_back('\n');
    key.append(topic);
    key.push_back('\n');
    key.append(std::to_string(partition));
    return key;
}

}  // namespace tinymq::broker
