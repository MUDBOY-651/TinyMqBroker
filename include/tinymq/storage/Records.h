#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace tinymq::storage {

struct StoredMessage {
    int64_t offset = 0;
    int64_t timestamp_ms = 0;
    std::vector<uint8_t> key;
    std::vector<uint8_t> payload;
};

struct FetchResult {
    std::vector<StoredMessage> messages;
    int64_t next_offset = 0;
    size_t bytes_read = 0;
};

}  // namespace tinymq::storage
