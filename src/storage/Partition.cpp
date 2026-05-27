#include "tinymq/storage/Partition.h"

#include <algorithm>
#include <chrono>
#include <cctype>
#include <cstring>
#include <exception>
#include <future>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <utility>

namespace tinymq::storage {
namespace {

std::vector<uint8_t> toBytes(std::string_view data) {
    std::vector<uint8_t> bytes(data.size());
    if (!data.empty()) {
        std::memcpy(bytes.data(), data.data(), data.size());
    }
    return bytes;
}

int64_t currentTimeMillis() {
    const auto now = std::chrono::system_clock::now();
    const auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch());
    return static_cast<int64_t>(millis.count());
}

}  // namespace

struct Partition::AppendRequest {
    StoredMessage message;
    int64_t offset = -1;
    std::promise<int64_t> completion;
};

Partition::Partition(PartitionOptions options)
    : options_(std::move(options)), next_offset_(0) {
    validateOptions();
    partition_dir_ = options_.data_dir / options_.topic /
                     ("partition_" + std::to_string(options_.partition_id));
    loadSegments();
    writer_thread_ = std::thread([this] { writerLoop(); });
}

Partition::~Partition() {
    append_queue_.close();
    if (writer_thread_.joinable()) {
        writer_thread_.join();
    }
}

int64_t Partition::append(std::string_view key, std::string_view payload) {
    auto request = std::make_shared<AppendRequest>();
    request->message = makeMessage(key, payload);
    auto future = request->completion.get_future();

    if (!append_queue_.push(std::move(request))) {
        throw std::runtime_error("partition append queue is closed");
    }

    return future.get();
}

FetchResult Partition::fetch(int64_t start_offset, int32_t max_bytes) const {
    std::lock_guard<std::mutex> lock(mutex_);
    FetchResult result;
    if (segments_.empty()) {
        result.next_offset = next_offset_;
        return result;
    }

    int64_t current_offset = start_offset;
    if (current_offset < segments_.front()->baseOffset()) {
        current_offset = segments_.front()->baseOffset();
    }
    result.next_offset = current_offset;
    if (max_bytes <= 0 || current_offset >= next_offset_) {
        if (current_offset > next_offset_) {
            result.next_offset = next_offset_;
        }
        return result;
    }

    size_t consumed_bytes = 0;
    const auto max_bytes_size = static_cast<size_t>(max_bytes);
    for (const auto& segment : segments_) {
        if (current_offset >= segment->nextOffset()) {
            continue;
        }
        if (current_offset < segment->baseOffset()) {
            current_offset = segment->baseOffset();
        }

        FetchResult partial =
            segment->read(current_offset,
                          static_cast<int32_t>(max_bytes_size - consumed_bytes));
        consumed_bytes += partial.bytes_read;
        result.bytes_read += partial.bytes_read;
        for (auto& message : partial.messages) {
            result.messages.push_back(std::move(message));
        }
        current_offset = partial.next_offset;
        result.next_offset = current_offset;

        if (consumed_bytes >= max_bytes_size || current_offset >= next_offset_) {
            break;
        }
    }

    return result;
}

void Partition::flush() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!segments_.empty()) {
        segments_.back()->flush();
    }
}

size_t Partition::trimBefore(int64_t offset) {
    std::lock_guard<std::mutex> lock(mutex_);
    size_t removed = 0;
    while (segments_.size() > 1 && segments_.front()->nextOffset() <= offset) {
        std::filesystem::remove(segments_.front()->path());
        segments_.erase(segments_.begin());
        ++removed;
    }
    return removed;
}

int64_t Partition::firstOffset() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (segments_.empty()) {
        return next_offset_;
    }
    return segments_.front()->baseOffset();
}

int64_t Partition::nextOffset() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return next_offset_;
}

size_t Partition::segmentCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return segments_.size();
}

std::vector<std::filesystem::path> Partition::segmentPaths() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::filesystem::path> paths;
    paths.reserve(segments_.size());
    for (const auto& segment : segments_) {
        paths.push_back(segment->path());
    }
    return paths;
}

PartitionWriterStats Partition::writerStats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    PartitionWriterStats stats;
    stats.append_batches_written = append_batches_written_;
    stats.append_records_written = append_records_written_;
    stats.max_append_batch_records = max_append_batch_records_;
    return stats;
}

const std::filesystem::path& Partition::dir() const {
    return partition_dir_;
}

void Partition::validateOptions() const {
    if (options_.topic.empty()) {
        throw std::invalid_argument("topic must not be empty");
    }
    if (options_.topic.find('/') != std::string::npos ||
        options_.topic.find('\\') != std::string::npos) {
        throw std::invalid_argument("topic must not contain path separators");
    }
    if (options_.partition_id < 0) {
        throw std::invalid_argument("partition id must be non-negative");
    }
    if (options_.segment_max_bytes <= LogSegment::kRecordHeaderBytes) {
        throw std::invalid_argument("segment max bytes is too small");
    }
    if (options_.append_batch_max_records == 0) {
        throw std::invalid_argument("append batch max records must be positive");
    }
    if (options_.append_batch_linger.count() < 0) {
        throw std::invalid_argument("append batch linger must be non-negative");
    }
}

void Partition::loadSegments() {
    std::filesystem::create_directories(partition_dir_);

    std::vector<std::pair<int64_t, std::filesystem::path>> files;
    for (const auto& entry : std::filesystem::directory_iterator(partition_dir_)) {
        if (!entry.is_regular_file()) {
            continue;
        }

        int64_t base_offset = 0;
        if (parseSegmentFileName(entry.path(), &base_offset)) {
            files.emplace_back(base_offset, entry.path());
        }
    }

    std::sort(files.begin(), files.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });

    if (files.empty()) {
        next_offset_ = 0;
        rollSegmentLocked();
        return;
    }

    for (size_t i = 0; i < files.size(); ++i) {
        const bool writable = i + 1 == files.size();
        auto segment = std::make_unique<LogSegment>(
            files[i].second, files[i].first, options_.segment_max_bytes, writable);
        if (!segments_.empty() &&
            segment->baseOffset() < segments_.back()->nextOffset()) {
            throw std::runtime_error("overlapping log segments in partition: " +
                                     partition_dir_.string());
        }
        segments_.push_back(std::move(segment));
    }

    next_offset_ = segments_.back()->nextOffset();
}

void Partition::writerLoop() {
    while (true) {
        std::vector<std::shared_ptr<AppendRequest>> batch =
            append_queue_.waitPopBatch(options_.append_batch_max_records,
                                       options_.append_batch_linger);
        if (batch.empty()) {
            return;
        }

        appendBatch(batch);
    }
}

void Partition::appendBatch(
    const std::vector<std::shared_ptr<AppendRequest>>& batch) {
    std::exception_ptr error;
    size_t completed = 0;

    try {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& request : batch) {
            request->message.offset = next_offset_;
            appendMessageLocked(request->message);
            request->offset = request->message.offset;
            ++next_offset_;
            ++completed;
        }

        ++append_batches_written_;
        append_records_written_ += completed;
        max_append_batch_records_ =
            std::max(max_append_batch_records_, completed);
    } catch (...) {
        error = std::current_exception();
    }

    for (size_t i = 0; i < completed; ++i) {
        batch[i]->completion.set_value(batch[i]->offset);
    }

    if (error) {
        for (size_t i = completed; i < batch.size(); ++i) {
            batch[i]->completion.set_exception(error);
        }
    }
}

void Partition::appendMessageLocked(const StoredMessage& message) {
    if (segments_.empty()) {
        rollSegmentLocked();
    }
    if (segments_.back()->isFullFor(message)) {
        rollSegmentLocked();
    }

    segments_.back()->append(message);
}

void Partition::rollSegmentLocked() {
    const int64_t base_offset = next_offset_;
    const std::filesystem::path path = partition_dir_ / segmentFileName(base_offset);
    segments_.push_back(std::make_unique<LogSegment>(
        path, base_offset, options_.segment_max_bytes, true));
}

StoredMessage Partition::makeMessage(std::string_view key,
                                     std::string_view payload) const {
    StoredMessage message;
    message.timestamp_ms = currentTimeMillis();
    message.key = toBytes(key);
    message.payload = toBytes(payload);
    return message;
}

std::string Partition::segmentFileName(int64_t base_offset) {
    std::ostringstream output;
    output << std::setw(20) << std::setfill('0') << base_offset << ".log";
    return output.str();
}

bool Partition::parseSegmentFileName(const std::filesystem::path& path,
                                     int64_t* base_offset) {
    const std::string filename = path.filename().string();
    if (filename.size() != 24 || filename.substr(20) != ".log") {
        return false;
    }

    int64_t value = 0;
    for (size_t i = 0; i < 20; ++i) {
        const unsigned char ch = static_cast<unsigned char>(filename[i]);
        if (!std::isdigit(ch)) {
            return false;
        }
        value = value * 10 + static_cast<int64_t>(filename[i] - '0');
    }

    *base_offset = value;
    return true;
}

}  // namespace tinymq::storage
