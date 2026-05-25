#pragma once

#include "tinymq/net/Buffer.h"

#include <flatbuffers/flatbuffer_builder.h>

#include <cstddef>
#include <cstdint>
#include <memory>

namespace tinymq::protocol {

enum class MessageType : int32_t {
    kProduceRequest = 1,
    kProduceResponse = 2,
    kFetchRequest = 3,
    kFetchResponse = 4,
    kMetadataRequest = 5,
    kMetadataResponse = 6,
    kOffsetCommitRequest = 7,
    kOffsetCommitResponse = 8,
    kOffsetFetchRequest = 9,
    kOffsetFetchResponse = 10,
};

struct ParsedMessage {
    int32_t msg_type = 0;
    const uint8_t* payload = nullptr;
    size_t payload_len = 0;
};

class Codec {
public:
    static constexpr size_t kLengthFieldBytes = 4;
    static constexpr size_t kMessageTypeBytes = 4;
    static constexpr size_t kHeaderBytes = kLengthFieldBytes + kMessageTypeBytes;
    static constexpr size_t kMaxFrameBytes = 64 * 1024 * 1024;

    // Returns nullptr when a full frame is not available yet.
    //
    // ParsedMessage::payload points into Buffer storage and is valid until the
    // Buffer is modified again. The parsed frame is consumed from the Buffer.
    static std::unique_ptr<ParsedMessage> tryParse(tinymq::net::Buffer* buf);

    // Wire format:
    //   total_length: 4 bytes big-endian, equals message_type + payload bytes
    //   message_type: 4 bytes big-endian
    //   payload: FlatBuffers bytes
    static void serialize(tinymq::net::Buffer* output,
                          int32_t msg_type,
                          const flatbuffers::FlatBufferBuilder& builder);

private:
    static uint32_t readBigEndian32(const char* data);
    static void appendBigEndian32(tinymq::net::Buffer* output, uint32_t value);
};

inline int32_t toWireType(MessageType type) {
    return static_cast<int32_t>(type);
}

}  // namespace tinymq::protocol
