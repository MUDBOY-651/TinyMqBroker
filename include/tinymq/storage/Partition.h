#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/storage/LogSegment.h"
#include "tinymq/storage/Records.h"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace tinymq::storage {

struct PartitionOptions {
    std::filesystem::path data_dir = "data";
    std::string topic;
    int32_t partition_id = 0;
    size_t segment_max_bytes = 64 * 1024 * 1024;
};

class Partition : private tinymq::NonCopyable {
public:
    explicit Partition(PartitionOptions options);

    int64_t append(std::string_view key, std::string_view payload);
    FetchResult fetch(int64_t start_offset, int32_t max_bytes) const;
    void flush();

    // Deletes whole segment files whose last offset is strictly before offset.
    // The active segment is always kept, even if it is empty.
    size_t trimBefore(int64_t offset);

    int64_t firstOffset() const;
    int64_t nextOffset() const;
    size_t segmentCount() const;
    std::vector<std::filesystem::path> segmentPaths() const;
    const std::filesystem::path& dir() const;

private:
    void validateOptions() const;
    void loadSegments();
    void rollSegmentLocked();
    StoredMessage makeMessageLocked(std::string_view key, std::string_view payload) const;

    static std::string segmentFileName(int64_t base_offset);
    static bool parseSegmentFileName(const std::filesystem::path& path,
                                     int64_t* base_offset);

    PartitionOptions options_;
    std::filesystem::path partition_dir_;
    std::vector<std::unique_ptr<LogSegment>> segments_;
    int64_t next_offset_;
    mutable std::mutex mutex_;
};

}  // namespace tinymq::storage
