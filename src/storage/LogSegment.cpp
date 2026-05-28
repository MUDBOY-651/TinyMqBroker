#include "tinymq/storage/LogSegment.h"

#include "broker_protocol_generated.h"

#include <flatbuffers/flatbuffers.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <utility>

namespace tinymq::storage {
namespace {

uint32_t readBigEndian32(const uint8_t* data) {
    return (static_cast<uint32_t>(data[0]) << 24U) |
           (static_cast<uint32_t>(data[1]) << 16U) |
           (static_cast<uint32_t>(data[2]) << 8U) |
           static_cast<uint32_t>(data[3]);
}

uint64_t readBigEndian64(const uint8_t* data) {
    uint64_t value = 0;
    for (size_t i = 0; i < 8; ++i) {
        value = (value << 8U) | static_cast<uint64_t>(data[i]);
    }
    return value;
}

void writeBigEndian32(uint8_t* data, uint32_t value) {
    data[0] = static_cast<uint8_t>((value >> 24U) & 0xffU);
    data[1] = static_cast<uint8_t>((value >> 16U) & 0xffU);
    data[2] = static_cast<uint8_t>((value >> 8U) & 0xffU);
    data[3] = static_cast<uint8_t>(value & 0xffU);
}

void writeBigEndian64(uint8_t* data, uint64_t value) {
    for (size_t i = 0; i < 8; ++i) {
        const size_t shift = (7 - i) * 8;
        data[i] = static_cast<uint8_t>((value >> shift) & 0xffU);
    }
}

std::vector<uint8_t> copyFlatbuffersVector(
    const flatbuffers::Vector<uint8_t>* source) {
    if (source == nullptr || source->size() == 0) {
        return {};
    }

    const auto* begin = source->data();
    return std::vector<uint8_t>(begin, begin + source->size());
}

}  // namespace

LogSegment::LogSegment(std::filesystem::path path,
                       int64_t base_offset,
                       size_t max_segment_bytes,
                       bool writable)
    : path_(std::move(path)),
      base_offset_(base_offset),
      max_segment_bytes_(max_segment_bytes),
      bytes_written_(0),
      writable_(false) {
    if (base_offset_ < 0) {
        throw std::invalid_argument("segment base offset must be non-negative");
    }

    if (std::filesystem::exists(path_)) {
        scanExistingFile();
    } else if (!writable) {
        throw std::runtime_error("segment file does not exist: " + path_.string());
    }

    if (writable) {
        openWriter();
    }
}

LogSegment::~LogSegment() {
    flush();
}

size_t LogSegment::append(const StoredMessage& message) {
    if (!writable_) {
        throw std::runtime_error("cannot append to a read-only segment");
    }
    if (message.offset != nextOffset()) {
        throw std::runtime_error("append offset does not match segment next offset");
    }

    std::vector<uint8_t> record = encodeRecord(message);
    const size_t position = bytes_written_;
    writer_.write(reinterpret_cast<const char*>(record.data()),
                  static_cast<std::streamsize>(record.size()));
    if (!writer_) {
        throw std::runtime_error("failed to append segment file: " + path_.string());
    }

    record_positions_.push_back(position);
    bytes_written_ += record.size();
    return record.size();
}

FetchResult LogSegment::read(int64_t start_offset, int32_t max_bytes) const {
    flush();

    FetchResult result;
    if (start_offset < base_offset_) {
        start_offset = base_offset_;
    }
    result.next_offset = start_offset;

    if (max_bytes <= 0 || start_offset >= nextOffset()) {
        return result;
    }

    std::ifstream input(path_, std::ios::binary);
    if (!input) {
        throw std::runtime_error("failed to open segment file: " + path_.string());
    }

    const auto start_index = static_cast<size_t>(start_offset - base_offset_);
    size_t consumed_bytes = 0;
    for (size_t index = start_index; index < record_positions_.size(); ++index) {
        const size_t position = record_positions_[index];
        const size_t next_position =
            index + 1 < record_positions_.size() ? record_positions_[index + 1]
                                                  : bytes_written_;
        const size_t record_bytes = next_position - position;

        if (!result.messages.empty() &&
            consumed_bytes + record_bytes > static_cast<size_t>(max_bytes)) {
            break;
        }

        const int64_t expected_offset =
            base_offset_ + static_cast<int64_t>(index);
        DecodedRecord decoded = readRecordAt(input, position, expected_offset);
        result.messages.push_back(std::move(decoded.message));
        consumed_bytes += record_bytes;
        result.bytes_read += record_bytes;
        result.next_offset = expected_offset + 1;

        if (consumed_bytes >= static_cast<size_t>(max_bytes)) {
            break;
        }
    }

    return result;
}

void LogSegment::flush() const {
    if (writer_.is_open()) {
        writer_.flush();
    }
}

bool LogSegment::isFullFor(const StoredMessage& message) const {
    if (bytes_written_ == 0) {
        return false;
    }
    return bytes_written_ + serializedRecordSize(message) > max_segment_bytes_;
}

bool LogSegment::containsOffset(int64_t offset) const {
    return offset >= base_offset_ && offset < nextOffset();
}

int64_t LogSegment::baseOffset() const {
    return base_offset_;
}

int64_t LogSegment::nextOffset() const {
    return base_offset_ + static_cast<int64_t>(record_positions_.size());
}

size_t LogSegment::sizeBytes() const {
    return bytes_written_;
}

const std::filesystem::path& LogSegment::path() const {
    return path_;
}

size_t LogSegment::serializedRecordSize(const StoredMessage& message) {
    return encodeRecord(message).size();
}

void LogSegment::scanExistingFile() {
    const uintmax_t file_size_u64 = std::filesystem::file_size(path_);
    if (file_size_u64 > static_cast<uintmax_t>(std::numeric_limits<size_t>::max())) {
        throw std::runtime_error("segment file is too large to map into size_t");
    }

    const auto file_size = static_cast<size_t>(file_size_u64);
    std::ifstream input(path_, std::ios::binary);
    if (!input) {
        throw std::runtime_error("failed to open segment file: " + path_.string());
    }

    size_t position = 0;
    int64_t expected_offset = base_offset_;
    while (position < file_size) {
        if (file_size - position < kRecordHeaderBytes) {
            throw std::runtime_error("truncated segment record header: " +
                                     path_.string());
        }

        std::vector<uint8_t> header(kRecordHeaderBytes);
        input.seekg(static_cast<std::streamoff>(position));
        input.read(reinterpret_cast<char*>(header.data()),
                   static_cast<std::streamsize>(header.size()));
        if (!input) {
            throw std::runtime_error("failed to read segment record header: " +
                                     path_.string());
        }

        const size_t message_len = readBigEndian32(header.data());
        if (message_len == 0) {
            throw std::runtime_error("invalid zero-length segment record: " +
                                     path_.string());
        }

        const size_t record_bytes = kRecordHeaderBytes + message_len;
        if (file_size - position < record_bytes) {
            throw std::runtime_error("truncated segment record payload: " +
                                     path_.string());
        }

        std::vector<uint8_t> record(record_bytes);
        std::copy(header.begin(), header.end(), record.begin());
        input.read(reinterpret_cast<char*>(record.data() + kRecordHeaderBytes),
                   static_cast<std::streamsize>(message_len));
        if (!input) {
            throw std::runtime_error("failed to read segment record payload: " +
                                     path_.string());
        }

        (void)decodeRecord(expected_offset, record.data(), record.size());
        record_positions_.push_back(position);
        position += record_bytes;
        ++expected_offset;
    }

    bytes_written_ = position;
}

void LogSegment::openWriter() {
    writer_.open(path_, std::ios::binary | std::ios::app);
    if (!writer_) {
        throw std::runtime_error("failed to open segment writer: " + path_.string());
    }
    writable_ = true;
}

std::vector<uint8_t> LogSegment::encodeRecord(const StoredMessage& message) {
    flatbuffers::FlatBufferBuilder builder;
    auto key = builder.CreateVector(message.key);
    auto payload = builder.CreateVector(message.payload);
    auto fb_message = tinymq::protocol::CreateMessage(
        builder, message.offset, key, payload, message.timestamp_ms);
    builder.Finish(fb_message);

    if (builder.GetSize() >
        static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
        throw std::runtime_error("stored message exceeds 32-bit record length");
    }

    const auto message_len = static_cast<uint32_t>(builder.GetSize());
    std::vector<uint8_t> record(kRecordHeaderBytes + builder.GetSize());
    writeBigEndian32(record.data(), message_len);
    writeBigEndian64(record.data() + 4,
                     static_cast<uint64_t>(message.timestamp_ms));
    std::memcpy(record.data() + kRecordHeaderBytes, builder.GetBufferPointer(),
                builder.GetSize());
    return record;
}

LogSegment::DecodedRecord LogSegment::decodeRecord(int64_t expected_offset,
                                                   const uint8_t* record,
                                                   size_t record_bytes) {
    if (record_bytes < kRecordHeaderBytes) {
        throw std::runtime_error("record is smaller than header");
    }

    const size_t message_len = readBigEndian32(record);
    if (message_len == 0 || message_len + kRecordHeaderBytes != record_bytes) {
        throw std::runtime_error("invalid segment record length");
    }

    const int64_t header_timestamp =
        static_cast<int64_t>(readBigEndian64(record + 4));
    const uint8_t* message_data = record + kRecordHeaderBytes;

    flatbuffers::Verifier verifier(message_data, message_len);
    if (!verifier.VerifyBuffer<tinymq::protocol::Message>(nullptr)) {
        throw std::runtime_error("invalid flatbuffers message in segment");
    }

    const auto* fb_message =
        flatbuffers::GetRoot<tinymq::protocol::Message>(message_data);
    StoredMessage message;
    message.offset = fb_message->offset();
    message.timestamp_ms = fb_message->timestamp();
    message.key = copyFlatbuffersVector(fb_message->key());
    message.payload = copyFlatbuffersVector(fb_message->payload());

    if (message.offset != expected_offset) {
        throw std::runtime_error("stored message offset does not match segment");
    }
    if (message.timestamp_ms != header_timestamp) {
        throw std::runtime_error("stored message timestamp does not match header");
    }

    DecodedRecord decoded;
    decoded.message = std::move(message);
    decoded.record_bytes = record_bytes;
    return decoded;
}

LogSegment::DecodedRecord LogSegment::readRecordAt(std::ifstream& input,
                                                   size_t position,
                                                   int64_t expected_offset) const {
    if (position + kRecordHeaderBytes > bytes_written_) {
        throw std::runtime_error("record position is outside segment");
    }

    std::vector<uint8_t> header(kRecordHeaderBytes);
    input.clear();
    input.seekg(static_cast<std::streamoff>(position));
    input.read(reinterpret_cast<char*>(header.data()),
               static_cast<std::streamsize>(header.size()));
    if (!input) {
        throw std::runtime_error("failed to read segment record header: " +
                                 path_.string());
    }

    const size_t message_len = readBigEndian32(header.data());
    const size_t record_bytes = kRecordHeaderBytes + message_len;
    if (position + record_bytes > bytes_written_) {
        throw std::runtime_error("record length is outside segment");
    }

    std::vector<uint8_t> record(record_bytes);
    std::copy(header.begin(), header.end(), record.begin());
    input.read(reinterpret_cast<char*>(record.data() + kRecordHeaderBytes),
               static_cast<std::streamsize>(message_len));
    if (!input) {
        throw std::runtime_error("failed to read segment record payload: " +
                                 path_.string());
    }

    return decodeRecord(expected_offset, record.data(), record.size());
}

}  // namespace tinymq::storage
