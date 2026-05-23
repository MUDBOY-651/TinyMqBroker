#include "tinymq/protocol/Codec.h"

#include <flatbuffers/flatbuffers.h>

#include <arpa/inet.h>

#include <cstring>
#include <stdexcept>

namespace tinymq::protocol {

std::unique_ptr<ParsedMessage> Codec::tryParse(tinymq::net::Buffer* buf) {
    if (buf->readableBytes() < kLengthFieldBytes) {
        return nullptr;
    }

    const uint32_t total_length = readBigEndian32(buf->peek());
    if (total_length < kMessageTypeBytes) {
        throw std::runtime_error("invalid frame length: smaller than message type");
    }
    if (total_length > kMaxFrameBytes) {
        throw std::runtime_error("invalid frame length: exceeds max frame size");
    }

    const size_t frame_bytes = kLengthFieldBytes + total_length;
    if (buf->readableBytes() < frame_bytes) {
        return nullptr;
    }

    const char* frame = buf->peek() + kLengthFieldBytes;
    const auto msg_type = static_cast<int32_t>(readBigEndian32(frame));
    const auto* payload =
        reinterpret_cast<const uint8_t*>(frame + kMessageTypeBytes);
    const size_t payload_len = total_length - kMessageTypeBytes;

    auto parsed = std::make_unique<ParsedMessage>();
    parsed->msg_type = msg_type;
    parsed->payload = payload;
    parsed->payload_len = payload_len;

    buf->retrieve(frame_bytes);
    return parsed;
}

void Codec::serialize(tinymq::net::Buffer* output,
                      int32_t msg_type,
                      const flatbuffers::FlatBufferBuilder& builder) {
    if (builder.GetSize() > kMaxFrameBytes - kMessageTypeBytes) {
        throw std::runtime_error("flatbuffer payload exceeds max frame size");
    }

    const auto payload_len = static_cast<uint32_t>(builder.GetSize());
    const uint32_t total_length =
        static_cast<uint32_t>(kMessageTypeBytes) + payload_len;

    appendBigEndian32(output, total_length);
    appendBigEndian32(output, static_cast<uint32_t>(msg_type));
    output->append(builder.GetBufferPointer(), payload_len);
}

uint32_t Codec::readBigEndian32(const char* data) {
    uint32_t be32 = 0;
    std::memcpy(&be32, data, sizeof be32);
    return ntohl(be32);
}

void Codec::appendBigEndian32(tinymq::net::Buffer* output, uint32_t value) {
    const uint32_t be32 = htonl(value);
    output->append(&be32, sizeof be32);
}

}  // namespace tinymq::protocol
