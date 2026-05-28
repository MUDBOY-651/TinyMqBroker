#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/storage/Records.h"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <vector>

namespace tinymq::storage {

class LogSegment : private tinymq::NonCopyable {
public:
    static constexpr size_t kRecordHeaderBytes = 12;

    LogSegment(std::filesystem::path path,
               int64_t base_offset,
               size_t max_segment_bytes,
               bool writable);
    ~LogSegment();

    size_t append(const StoredMessage& message);
    FetchResult read(int64_t start_offset, int32_t max_bytes) const;
    void flush() const;

    bool isFullFor(const StoredMessage& message) const;
    bool containsOffset(int64_t offset) const;

    int64_t baseOffset() const;
    int64_t nextOffset() const;
    size_t sizeBytes() const;
    const std::filesystem::path& path() const;

    static size_t serializedRecordSize(const StoredMessage& message);

private:
    struct DecodedRecord {
        StoredMessage message;
        size_t record_bytes = 0;
    };

    void scanExistingFile();
    void openWriter();

    static std::vector<uint8_t> encodeRecord(const StoredMessage& message);
    static DecodedRecord decodeRecord(int64_t expected_offset,
                                      const uint8_t* record,
                                      size_t record_bytes);
    DecodedRecord readRecordAt(std::ifstream& input,
                               size_t position,
                               int64_t expected_offset) const;

    std::filesystem::path path_;
    int64_t base_offset_;
    size_t max_segment_bytes_;
    size_t bytes_written_;
    std::vector<size_t> record_positions_;
    bool writable_;
    mutable std::ofstream writer_;
};

}  // namespace tinymq::storage
