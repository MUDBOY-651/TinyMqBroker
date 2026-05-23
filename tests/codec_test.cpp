#include "tinymq/net/Buffer.h"
#include "tinymq/protocol/Codec.h"

#include "broker_protocol_generated.h"

#include <flatbuffers/flatbuffers.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

namespace {

using tinymq::net::Buffer;
using tinymq::protocol::Codec;
using tinymq::protocol::MessageType;
using tinymq::protocol::ParsedMessage;

flatbuffers::FlatBufferBuilder makeProduceRequest(const std::string& topic,
                                                   int32_t partition,
                                                   const std::string& key,
                                                   const std::string& payload) {
    flatbuffers::FlatBufferBuilder builder;
    auto fb_topic = builder.CreateString(topic);
    auto fb_key = builder.CreateVector(
        reinterpret_cast<const uint8_t*>(key.data()), key.size());
    auto fb_payload = builder.CreateVector(
        reinterpret_cast<const uint8_t*>(payload.data()), payload.size());
    auto req = tinymq::protocol::CreateProduceRequest(
        builder, fb_topic, partition, fb_key, fb_payload);
    builder.Finish(req);
    return builder;
}

std::string serializeProduceRequest(const std::string& topic,
                                    int32_t partition,
                                    const std::string& key,
                                    const std::string& payload) {
    auto builder = makeProduceRequest(topic, partition, key, payload);
    Buffer output;
    Codec::serialize(&output, tinymq::protocol::toWireType(MessageType::kProduceRequest),
                     builder);
    return std::string(output.peek(), output.readableBytes());
}

void assertProduceRequest(const ParsedMessage& parsed,
                          const std::string& topic,
                          int32_t partition,
                          const std::string& key,
                          const std::string& payload) {
    ASSERT_EQ(parsed.msg_type,
              tinymq::protocol::toWireType(MessageType::kProduceRequest));

    const auto* req =
        flatbuffers::GetRoot<tinymq::protocol::ProduceRequest>(parsed.payload);
    ASSERT_NE(req, nullptr);
    ASSERT_NE(req->topic(), nullptr);
    ASSERT_NE(req->key(), nullptr);
    ASSERT_NE(req->payload(), nullptr);
    EXPECT_EQ(req->topic()->str(), topic);
    EXPECT_EQ(req->partition(), partition);

    std::string actual_key(reinterpret_cast<const char*>(req->key()->data()),
                           req->key()->size());
    std::string actual_payload(
        reinterpret_cast<const char*>(req->payload()->data()), req->payload()->size());
    EXPECT_EQ(actual_key, key);
    EXPECT_EQ(actual_payload, payload);
}

TEST(CodecTest, ProduceEncodeDecode) {
    auto builder = makeProduceRequest("orders", -1, "user-42", "hello");
    Buffer output;
    Codec::serialize(&output, tinymq::protocol::toWireType(MessageType::kProduceRequest),
                     builder);

    auto parsed = Codec::tryParse(&output);
    ASSERT_NE(parsed, nullptr);
    assertProduceRequest(*parsed, "orders", -1, "user-42", "hello");
    EXPECT_EQ(output.readableBytes(), 0U);
}

TEST(CodecTest, HalfPacketDoesNotConsumeBuffer) {
    std::string frame =
        serializeProduceRequest("half_packet", 3, "key", "payload");

    Buffer input;
    input.append(frame.data(), 2);
    auto parsed = Codec::tryParse(&input);
    EXPECT_EQ(parsed, nullptr);
    EXPECT_EQ(input.readableBytes(), 2U);

    input.append(frame.data() + 2, frame.size() - 2);
    parsed = Codec::tryParse(&input);
    ASSERT_NE(parsed, nullptr);
    assertProduceRequest(*parsed, "half_packet", 3, "key", "payload");
    EXPECT_EQ(input.readableBytes(), 0U);
}

TEST(CodecTest, StickyPacketsCanBeParsedInSequence) {
    std::string first = serializeProduceRequest("first", 0, "k1", "payload-1");
    std::string second = serializeProduceRequest("second", 1, "k2", "payload-2");

    Buffer input;
    input.append(first);
    input.append(second);

    auto parsed = Codec::tryParse(&input);
    ASSERT_NE(parsed, nullptr);
    assertProduceRequest(*parsed, "first", 0, "k1", "payload-1");

    parsed = Codec::tryParse(&input);
    ASSERT_NE(parsed, nullptr);
    assertProduceRequest(*parsed, "second", 1, "k2", "payload-2");

    parsed = Codec::tryParse(&input);
    EXPECT_EQ(parsed, nullptr);
    EXPECT_EQ(input.readableBytes(), 0U);
}

TEST(CodecTest, StickyPacketWithTrailingHalfPacket) {
    std::string complete = serializeProduceRequest("complete", 2, "k", "done");
    std::string half = serializeProduceRequest("waiting", 5, "hk", "later");

    Buffer input;
    input.append(complete);
    input.append(half.data(), half.size() / 2);

    auto parsed = Codec::tryParse(&input);
    ASSERT_NE(parsed, nullptr);
    assertProduceRequest(*parsed, "complete", 2, "k", "done");

    parsed = Codec::tryParse(&input);
    EXPECT_EQ(parsed, nullptr);
    EXPECT_EQ(input.readableBytes(), half.size() / 2);

    input.append(half.data() + half.size() / 2, half.size() - half.size() / 2);
    parsed = Codec::tryParse(&input);
    ASSERT_NE(parsed, nullptr);
    assertProduceRequest(*parsed, "waiting", 5, "hk", "later");
    EXPECT_EQ(input.readableBytes(), 0U);
}

}  // namespace
