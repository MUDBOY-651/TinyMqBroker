#include "tinymq/broker/Broker.h"
#include "tinymq/broker/BrokerHandler.h"
#include "tinymq/net/Buffer.h"
#include "tinymq/protocol/Codec.h"

#include "broker_protocol_generated.h"

#include <flatbuffers/flatbuffers.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <future>
#include <string>
#include <thread>
#include <vector>

namespace {

class TempDir {
public:
    TempDir() {
        const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
        path_ = std::filesystem::temp_directory_path() /
                ("tinymq_broker_test_" + std::to_string(now));
        std::filesystem::create_directories(path_);
    }

    ~TempDir() {
        std::error_code ignored;
        std::filesystem::remove_all(path_, ignored);
    }

    const std::filesystem::path& path() const {
        return path_;
    }

private:
    std::filesystem::path path_;
};

tinymq::broker::BrokerOptions makeOptions(const std::filesystem::path& dir,
                                          int32_t partitions = 3) {
    tinymq::broker::BrokerOptions options;
    options.data_dir = dir;
    options.default_partitions = partitions;
    options.segment_max_bytes = 1024 * 1024;
    return options;
}

std::string toString(const std::vector<uint8_t>& bytes) {
    return std::string(bytes.begin(), bytes.end());
}

std::string bufferToString(const tinymq::net::Buffer& buffer) {
    return std::string(buffer.peek(), buffer.readableBytes());
}

std::string serializeProduceRequest(const std::string& topic,
                                    int32_t partition,
                                    const std::string& key,
                                    const std::string& payload) {
    flatbuffers::FlatBufferBuilder builder;
    auto fb_topic = builder.CreateString(topic);
    auto fb_key = builder.CreateVector(
        reinterpret_cast<const uint8_t*>(key.data()), key.size());
    auto fb_payload = builder.CreateVector(
        reinterpret_cast<const uint8_t*>(payload.data()), payload.size());
    auto request = tinymq::protocol::CreateProduceRequest(
        builder, fb_topic, partition, fb_key, fb_payload);
    builder.Finish(request);

    tinymq::net::Buffer output;
    tinymq::protocol::Codec::serialize(
        &output, tinymq::protocol::toWireType(
                     tinymq::protocol::MessageType::kProduceRequest),
        builder);
    return bufferToString(output);
}

std::string serializeFetchRequest(const std::string& topic,
                                  int32_t partition,
                                  int64_t start_offset,
                                  int32_t max_bytes,
                                  int32_t max_wait_ms = 0,
                                  const std::string& group = "") {
    flatbuffers::FlatBufferBuilder builder;
    auto fb_topic = builder.CreateString(topic);
    auto fb_group = builder.CreateString(group);
    auto request = tinymq::protocol::CreateFetchRequest(
        builder, fb_topic, partition, start_offset, max_bytes, max_wait_ms,
        fb_group);
    builder.Finish(request);

    tinymq::net::Buffer output;
    tinymq::protocol::Codec::serialize(
        &output, tinymq::protocol::toWireType(
                     tinymq::protocol::MessageType::kFetchRequest),
        builder);
    return bufferToString(output);
}

std::string serializeOffsetCommitRequest(const std::string& group,
                                         const std::string& topic,
                                         int32_t partition,
                                         int64_t offset) {
    flatbuffers::FlatBufferBuilder builder;
    auto fb_group = builder.CreateString(group);
    auto fb_topic = builder.CreateString(topic);
    auto request = tinymq::protocol::CreateOffsetCommitRequest(
        builder, fb_group, fb_topic, partition, offset);
    builder.Finish(request);

    tinymq::net::Buffer output;
    tinymq::protocol::Codec::serialize(
        &output, tinymq::protocol::toWireType(
                     tinymq::protocol::MessageType::kOffsetCommitRequest),
        builder);
    return bufferToString(output);
}

std::string serializeOffsetFetchRequest(const std::string& group,
                                        const std::string& topic,
                                        int32_t partition) {
    flatbuffers::FlatBufferBuilder builder;
    auto fb_group = builder.CreateString(group);
    auto fb_topic = builder.CreateString(topic);
    auto request = tinymq::protocol::CreateOffsetFetchRequest(
        builder, fb_group, fb_topic, partition);
    builder.Finish(request);

    tinymq::net::Buffer output;
    tinymq::protocol::Codec::serialize(
        &output, tinymq::protocol::toWireType(
                     tinymq::protocol::MessageType::kOffsetFetchRequest),
        builder);
    return bufferToString(output);
}

std::string serializeMetadataRequest(const std::string& topic) {
    flatbuffers::FlatBufferBuilder builder;
    auto fb_topic = builder.CreateString(topic);
    auto request = tinymq::protocol::CreateMetadataRequest(builder, fb_topic);
    builder.Finish(request);

    tinymq::net::Buffer output;
    tinymq::protocol::Codec::serialize(
        &output, tinymq::protocol::toWireType(
                     tinymq::protocol::MessageType::kMetadataRequest),
        builder);
    return bufferToString(output);
}

std::string dispatch(tinymq::broker::BrokerHandler* handler,
                     const std::string& request_frame) {
    tinymq::net::Buffer input;
    input.append(request_frame);
    auto request = tinymq::protocol::Codec::tryParse(&input);
    EXPECT_NE(request, nullptr);

    tinymq::net::Buffer output;
    EXPECT_TRUE(handler->handle(*request, &output));
    return bufferToString(output);
}

std::unique_ptr<tinymq::protocol::ParsedMessage> parseResponse(
    tinymq::net::Buffer* response_buffer,
    const std::string& response_frame) {
    response_buffer->append(response_frame);
    return tinymq::protocol::Codec::tryParse(response_buffer);
}

TEST(BrokerTest, RoundRobinsUnkeyedProducesAcrossPartitions) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 3));

    auto first = broker.produce("orders", -1, "", "payload-0");
    auto second = broker.produce("orders", -1, "", "payload-1");
    auto third = broker.produce("orders", -1, "", "payload-2");
    auto fourth = broker.produce("orders", -1, "", "payload-3");

    ASSERT_TRUE(first.success);
    ASSERT_TRUE(second.success);
    ASSERT_TRUE(third.success);
    ASSERT_TRUE(fourth.success);
    EXPECT_EQ(first.partition, 0);
    EXPECT_EQ(second.partition, 1);
    EXPECT_EQ(third.partition, 2);
    EXPECT_EQ(fourth.partition, 0);
    EXPECT_EQ(fourth.offset, 1);

    auto fetched = broker.fetch("orders", 0, 0, 4096);
    ASSERT_TRUE(fetched.success);
    ASSERT_EQ(fetched.messages.size(), 2U);
    EXPECT_EQ(toString(fetched.messages[0].payload), "payload-0");
    EXPECT_EQ(toString(fetched.messages[1].payload), "payload-3");
    EXPECT_EQ(fetched.next_offset, 2);
}

TEST(BrokerTest, KeyedProducesStayOnTheSamePartition) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 4));

    auto first = broker.produce("orders", -1, "user-42", "created");
    auto second = broker.produce("orders", -1, "user-42", "paid");

    ASSERT_TRUE(first.success);
    ASSERT_TRUE(second.success);
    EXPECT_EQ(first.partition, second.partition);
    EXPECT_EQ(first.offset, 0);
    EXPECT_EQ(second.offset, 1);
}

TEST(BrokerTest, ExplicitPartitionRoutesToRequestedPartition) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 3));

    auto produced = broker.produce("orders", 2, "k", "payload");
    ASSERT_TRUE(produced.success);
    EXPECT_EQ(produced.partition, 2);
    EXPECT_EQ(produced.offset, 0);

    auto empty = broker.fetch("orders", 0, 0, 4096);
    ASSERT_TRUE(empty.success);
    EXPECT_TRUE(empty.messages.empty());

    auto fetched = broker.fetch("orders", 2, 0, 4096);
    ASSERT_TRUE(fetched.success);
    ASSERT_EQ(fetched.messages.size(), 1U);
    EXPECT_EQ(toString(fetched.messages[0].payload), "payload");
}

TEST(BrokerTest, ReportsUnknownTopicAndInvalidPartition) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 2));

    auto missing = broker.fetch("missing", 0, 0, 4096);
    EXPECT_FALSE(missing.success);
    EXPECT_EQ(missing.error_code, tinymq::broker::ErrorCode::kUnknownTopic);

    auto invalid = broker.produce("orders", 9, "k", "payload");
    EXPECT_FALSE(invalid.success);
    EXPECT_EQ(invalid.error_code, tinymq::broker::ErrorCode::kInvalidPartition);

    auto metadata = broker.metadata("");
    ASSERT_TRUE(metadata.success);
    EXPECT_TRUE(metadata.topics.empty());
}

TEST(BrokerTest, MetadataListsCreatedTopicsInNameOrder) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 2));

    ASSERT_TRUE(broker.produce("payments", 1, "k", "p").success);
    ASSERT_TRUE(broker.produce("orders", 0, "k", "p").success);

    auto all = broker.metadata("");
    ASSERT_TRUE(all.success);
    ASSERT_EQ(all.topics.size(), 2U);
    EXPECT_EQ(all.topics[0].name, "orders");
    EXPECT_EQ(all.topics[0].partitions, 2);
    EXPECT_EQ(all.topics[1].name, "payments");
    EXPECT_EQ(all.topics[1].partitions, 2);

    auto one = broker.metadata("orders");
    ASSERT_TRUE(one.success);
    ASSERT_EQ(one.topics.size(), 1U);
    EXPECT_EQ(one.topics[0].name, "orders");
}

TEST(BrokerTest, ConsumerGroupCommitFetchAndReadFromCommittedOffset) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 2));

    ASSERT_TRUE(broker.produce("orders", 0, "k0", "first").success);
    ASSERT_TRUE(broker.produce("orders", 0, "k1", "second").success);

    auto initial = broker.fetchOffset("workers", "orders", 0);
    ASSERT_TRUE(initial.success);
    EXPECT_EQ(initial.offset, 0);

    auto committed = broker.commitOffset("workers", "orders", 0, 1);
    ASSERT_TRUE(committed.success);
    EXPECT_EQ(committed.offset, 1);

    auto fetched_offset = broker.fetchOffset("workers", "orders", 0);
    ASSERT_TRUE(fetched_offset.success);
    EXPECT_EQ(fetched_offset.offset, 1);

    auto fetched = broker.fetchForGroup("workers", "orders", 0, -1, 4096);
    ASSERT_TRUE(fetched.success);
    ASSERT_EQ(fetched.messages.size(), 1U);
    EXPECT_EQ(fetched.messages[0].offset, 1);
    EXPECT_EQ(toString(fetched.messages[0].payload), "second");
}

TEST(BrokerTest, LongPollCompletesWhenNewMessageArrives) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 1));
    ASSERT_TRUE(broker.produce("orders", 0, "k0", "first").success);

    std::promise<tinymq::broker::BrokerFetchResult> promise;
    auto future = promise.get_future();
    broker.fetchOrWait("", "orders", 0, 1, 4096, 500,
                       [&promise](tinymq::broker::BrokerFetchResult result) {
                           promise.set_value(std::move(result));
                       });

    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    ASSERT_TRUE(broker.produce("orders", 0, "k1", "second").success);

    ASSERT_EQ(future.wait_for(std::chrono::seconds(1)),
              std::future_status::ready);
    auto result = future.get();
    ASSERT_TRUE(result.success);
    ASSERT_EQ(result.messages.size(), 1U);
    EXPECT_EQ(result.messages[0].offset, 1);
    EXPECT_EQ(toString(result.messages[0].payload), "second");
    EXPECT_EQ(result.next_offset, 2);
}

TEST(BrokerTest, LongPollTimesOutWithEmptyFetchResult) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 1));
    ASSERT_TRUE(broker.produce("orders", 0, "k0", "first").success);

    std::promise<tinymq::broker::BrokerFetchResult> promise;
    auto future = promise.get_future();
    broker.fetchOrWait("", "orders", 0, 1, 4096, 20,
                       [&promise](tinymq::broker::BrokerFetchResult result) {
                           promise.set_value(std::move(result));
                       });

    ASSERT_EQ(future.wait_for(std::chrono::seconds(1)),
              std::future_status::ready);
    auto result = future.get();
    ASSERT_TRUE(result.success);
    EXPECT_TRUE(result.messages.empty());
    EXPECT_EQ(result.next_offset, 1);
}

TEST(BrokerHandlerTest, ProduceFetchAndMetadataFramesRoundTrip) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 2));
    tinymq::broker::BrokerHandler handler(&broker);

    const std::string produce_response_frame =
        dispatch(&handler,
                 serializeProduceRequest("orders", -1, "user-1", "created"));
    tinymq::net::Buffer produce_response_buffer;
    auto produce_response =
        parseResponse(&produce_response_buffer, produce_response_frame);
    ASSERT_NE(produce_response, nullptr);
    ASSERT_EQ(produce_response->msg_type,
              tinymq::protocol::toWireType(
                  tinymq::protocol::MessageType::kProduceResponse));

    const auto* produce =
        flatbuffers::GetRoot<tinymq::protocol::ProduceResponse>(
            produce_response->payload);
    ASSERT_NE(produce, nullptr);
    ASSERT_TRUE(produce->success());
    EXPECT_EQ(produce->offset(), 0);
    const int32_t selected_partition = produce->partition();
    ASSERT_GE(selected_partition, 0);

    const std::string fetch_response_frame =
        dispatch(&handler, serializeFetchRequest("orders", selected_partition, 0,
                                                 4096));
    tinymq::net::Buffer fetch_response_buffer;
    auto fetch_response = parseResponse(&fetch_response_buffer, fetch_response_frame);
    ASSERT_NE(fetch_response, nullptr);
    ASSERT_EQ(fetch_response->msg_type,
              tinymq::protocol::toWireType(
                  tinymq::protocol::MessageType::kFetchResponse));

    const auto* fetch =
        flatbuffers::GetRoot<tinymq::protocol::FetchResponse>(
            fetch_response->payload);
    ASSERT_NE(fetch, nullptr);
    ASSERT_TRUE(fetch->success());
    ASSERT_NE(fetch->messages(), nullptr);
    ASSERT_EQ(fetch->messages()->size(), 1U);
    EXPECT_EQ(fetch->messages()->Get(0)->offset(), 0);
    EXPECT_EQ(fetch->messages()->Get(0)->payload()->size(), 7U);
    EXPECT_EQ(fetch->next_offset(), 1);

    const std::string metadata_response_frame =
        dispatch(&handler, serializeMetadataRequest(""));
    tinymq::net::Buffer metadata_response_buffer;
    auto metadata_response =
        parseResponse(&metadata_response_buffer, metadata_response_frame);
    ASSERT_NE(metadata_response, nullptr);
    ASSERT_EQ(metadata_response->msg_type,
              tinymq::protocol::toWireType(
                  tinymq::protocol::MessageType::kMetadataResponse));

    const auto* metadata =
        flatbuffers::GetRoot<tinymq::protocol::MetadataResponse>(
            metadata_response->payload);
    ASSERT_NE(metadata, nullptr);
    ASSERT_TRUE(metadata->success());
    ASSERT_NE(metadata->topics(), nullptr);
    ASSERT_EQ(metadata->topics()->size(), 1U);
    EXPECT_EQ(metadata->topics()->Get(0)->name()->str(), "orders");
    EXPECT_EQ(metadata->topics()->Get(0)->partitions(), 2);
}

TEST(BrokerHandlerTest, OffsetCommitAndFetchFramesRoundTrip) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 2));
    tinymq::broker::BrokerHandler handler(&broker);
    ASSERT_TRUE(broker.produce("orders", 0, "k", "payload").success);

    const std::string commit_response_frame =
        dispatch(&handler,
                 serializeOffsetCommitRequest("workers", "orders", 0, 1));
    tinymq::net::Buffer commit_response_buffer;
    auto commit_response =
        parseResponse(&commit_response_buffer, commit_response_frame);
    ASSERT_NE(commit_response, nullptr);
    ASSERT_EQ(commit_response->msg_type,
              tinymq::protocol::toWireType(
                  tinymq::protocol::MessageType::kOffsetCommitResponse));

    const auto* commit =
        flatbuffers::GetRoot<tinymq::protocol::OffsetCommitResponse>(
            commit_response->payload);
    ASSERT_NE(commit, nullptr);
    ASSERT_TRUE(commit->success());
    EXPECT_EQ(commit->offset(), 1);

    const std::string fetch_response_frame =
        dispatch(&handler, serializeOffsetFetchRequest("workers", "orders", 0));
    tinymq::net::Buffer fetch_response_buffer;
    auto fetch_response =
        parseResponse(&fetch_response_buffer, fetch_response_frame);
    ASSERT_NE(fetch_response, nullptr);
    ASSERT_EQ(fetch_response->msg_type,
              tinymq::protocol::toWireType(
                  tinymq::protocol::MessageType::kOffsetFetchResponse));

    const auto* fetch =
        flatbuffers::GetRoot<tinymq::protocol::OffsetFetchResponse>(
            fetch_response->payload);
    ASSERT_NE(fetch, nullptr);
    ASSERT_TRUE(fetch->success());
    EXPECT_EQ(fetch->offset(), 1);
}

TEST(BrokerHandlerTest, AsyncLongPollFetchFrameCompletesAfterProduce) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 1));
    tinymq::broker::BrokerHandler handler(&broker);
    ASSERT_TRUE(broker.produce("orders", 0, "k0", "first").success);

    tinymq::net::Buffer input;
    input.append(serializeFetchRequest("orders", 0, 1, 4096, 500));
    auto request = tinymq::protocol::Codec::tryParse(&input);
    ASSERT_NE(request, nullptr);

    std::promise<std::string> promise;
    auto future = promise.get_future();
    ASSERT_TRUE(handler.handleAsync(
        *request, [&promise](tinymq::net::Buffer response) {
            promise.set_value(bufferToString(response));
        }));

    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    ASSERT_TRUE(broker.produce("orders", 0, "k1", "second").success);

    ASSERT_EQ(future.wait_for(std::chrono::seconds(1)),
              std::future_status::ready);
    tinymq::net::Buffer response_buffer;
    auto response = parseResponse(&response_buffer, future.get());
    ASSERT_NE(response, nullptr);

    const auto* fetch =
        flatbuffers::GetRoot<tinymq::protocol::FetchResponse>(
            response->payload);
    ASSERT_NE(fetch, nullptr);
    ASSERT_TRUE(fetch->success());
    ASSERT_NE(fetch->messages(), nullptr);
    ASSERT_EQ(fetch->messages()->size(), 1U);
    EXPECT_EQ(fetch->messages()->Get(0)->offset(), 1);
    EXPECT_EQ(fetch->next_offset(), 2);
}

TEST(BrokerHandlerTest, InvalidPartitionReturnsProduceErrorFrame) {
    TempDir temp;
    tinymq::broker::Broker broker(makeOptions(temp.path(), 2));
    tinymq::broker::BrokerHandler handler(&broker);

    const std::string response_frame =
        dispatch(&handler, serializeProduceRequest("orders", 12, "k", "payload"));
    tinymq::net::Buffer response_buffer;
    auto response = parseResponse(&response_buffer, response_frame);
    ASSERT_NE(response, nullptr);

    const auto* produce =
        flatbuffers::GetRoot<tinymq::protocol::ProduceResponse>(
            response->payload);
    ASSERT_NE(produce, nullptr);
    EXPECT_FALSE(produce->success());
    EXPECT_EQ(produce->error_code(),
              tinymq::broker::toWireErrorCode(
                  tinymq::broker::ErrorCode::kInvalidPartition));
    EXPECT_EQ(produce->partition(), -1);
    EXPECT_EQ(produce->offset(), -1);
}

}  // namespace
