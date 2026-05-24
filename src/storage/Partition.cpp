#include "tinymq/storage/Partition.h"

#include <algorithm>
#include <chrono>
#include <cctype>
#include <cstring>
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

Partition::Partition(PartitionOptions options)
    : options_(std::move(options)), next_offset_(0) {
    validateOptions();
    partition_dir_ = options_.data_dir / options_.topic /
                     ("partition_" + std::to_string(options_.partition_id));
    loadSegments();
}

int64_t Partition::append(std::string_view key, std::string_view payload) {
    std::lock_guard<std::mutex> lock(mutex_);
    StoredMessage message = makeMessageLocked(key, payload);

    if (segments_.empty()) {
        rollSegmentLocked();
    }
    if (segments_.back()->isFullFor(message)) {
        rollSegmentLocked();
    }

    segments_.back()->append(message);
    ++next_offset_;
    return message.offset;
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
        for (auto& message : partial.messages) {
            consumed_bytes += LogSegment::serializedRecordSize(message);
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

void Partition::rollSegmentLocked() {
    const int64_t base_offset = next_offset_;
    const std::filesystem::path path = partition_dir_ / segmentFileName(base_offset);
    segments_.push_back(std::make_unique<LogSegment>(
        path, base_offset, options_.segment_max_bytes, true));
}

StoredMessage Partition::makeMessageLocked(std::string_view key,
                                           std::string_view payload) const {
    StoredMessage message;
    message.offset = next_offset_;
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
