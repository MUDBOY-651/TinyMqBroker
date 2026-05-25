#include "tinymq/broker/BrokerHandler.h"

#include "broker_protocol_generated.h"

#include <flatbuffers/flatbuffers.h>

#include <stdexcept>
#include <string_view>
#include <vector>

namespace tinymq::broker {
namespace {

template <typename T>
bool verifyPayload(const protocol::ParsedMessage& request) {
    flatbuffers::Verifier verifier(request.payload, request.payload_len);
    return verifier.VerifyBuffer<T>(nullptr);
}

std::string_view stringView(const flatbuffers::String* value) {
    if (value == nullptr) {
        return {};
    }
    return std::string_view(value->c_str(), value->size());
}

std::string_view bytesView(const flatbuffers::Vector<uint8_t>* value) {
    if (value == nullptr || value->size() == 0) {
        return {};
    }
    return std::string_view(reinterpret_cast<const char*>(value->data()),
                            value->size());
}

void serializeResponse(net::Buffer* output,
                       protocol::MessageType type,
                       const flatbuffers::FlatBufferBuilder& builder) {
    protocol::Codec::serialize(output, protocol::toWireType(type), builder);
}

void appendProduceResponse(net::Buffer* output, const ProduceResult& result) {
    flatbuffers::FlatBufferBuilder builder;
    auto response = protocol::CreateProduceResponse(
        builder, result.success, result.offset,
        toWireErrorCode(result.error_code), result.partition);
    builder.Finish(response);
    serializeResponse(output, protocol::MessageType::kProduceResponse, builder);
}

void appendFetchResponse(net::Buffer* output, const BrokerFetchResult& result) {
    flatbuffers::FlatBufferBuilder builder;
    std::vector<flatbuffers::Offset<protocol::Message>> messages;
    messages.reserve(result.messages.size());
    for (const auto& message : result.messages) {
        auto key = builder.CreateVector(message.key);
        auto payload = builder.CreateVector(message.payload);
        messages.push_back(protocol::CreateMessage(
            builder, message.offset, key, payload, message.timestamp_ms));
    }

    auto fb_messages = builder.CreateVector(messages);
    auto response = protocol::CreateFetchResponse(
        builder, result.success, toWireErrorCode(result.error_code), fb_messages,
        result.next_offset);
    builder.Finish(response);
    serializeResponse(output, protocol::MessageType::kFetchResponse, builder);
}

void appendMetadataResponse(net::Buffer* output, const MetadataResult& result) {
    flatbuffers::FlatBufferBuilder builder;
    std::vector<flatbuffers::Offset<protocol::TopicMetadata>> topics;
    topics.reserve(result.topics.size());
    for (const auto& topic : result.topics) {
        auto name = builder.CreateString(topic.name);
        topics.push_back(
            protocol::CreateTopicMetadata(builder, name, topic.partitions));
    }

    auto fb_topics = builder.CreateVector(topics);
    auto response = protocol::CreateMetadataResponse(
        builder, fb_topics, result.success, toWireErrorCode(result.error_code));
    builder.Finish(response);
    serializeResponse(output, protocol::MessageType::kMetadataResponse, builder);
}

void appendOffsetCommitResponse(net::Buffer* output, const OffsetResult& result) {
    flatbuffers::FlatBufferBuilder builder;
    auto response = protocol::CreateOffsetCommitResponse(
        builder, result.success, toWireErrorCode(result.error_code),
        result.offset);
    builder.Finish(response);
    serializeResponse(output, protocol::MessageType::kOffsetCommitResponse,
                      builder);
}

void appendOffsetFetchResponse(net::Buffer* output, const OffsetResult& result) {
    flatbuffers::FlatBufferBuilder builder;
    auto response = protocol::CreateOffsetFetchResponse(
        builder, result.success, toWireErrorCode(result.error_code),
        result.offset);
    builder.Finish(response);
    serializeResponse(output, protocol::MessageType::kOffsetFetchResponse,
                      builder);
}

}  // namespace

BrokerHandler::BrokerHandler(Broker* broker) : broker_(broker) {
    if (broker_ == nullptr) {
        throw std::invalid_argument("broker handler requires a broker");
    }
}

bool BrokerHandler::handle(const protocol::ParsedMessage& request,
                           net::Buffer* output) const {
    if (output == nullptr) {
        throw std::invalid_argument("broker handler output buffer is null");
    }

    switch (request.msg_type) {
        case static_cast<int32_t>(protocol::MessageType::kProduceRequest):
            handleProduce(request, output);
            return true;
        case static_cast<int32_t>(protocol::MessageType::kFetchRequest):
            handleFetch(request, output);
            return true;
        case static_cast<int32_t>(protocol::MessageType::kMetadataRequest):
            handleMetadata(request, output);
            return true;
        case static_cast<int32_t>(protocol::MessageType::kOffsetCommitRequest):
            handleOffsetCommit(request, output);
            return true;
        case static_cast<int32_t>(protocol::MessageType::kOffsetFetchRequest):
            handleOffsetFetch(request, output);
            return true;
        default:
            return false;
    }
}

bool BrokerHandler::handleAsync(const protocol::ParsedMessage& request,
                                ResponseCallback callback) const {
    if (!callback) {
        throw std::invalid_argument("broker handler response callback is empty");
    }

    if (request.msg_type ==
        static_cast<int32_t>(protocol::MessageType::kFetchRequest)) {
        handleFetchAsync(request, std::move(callback));
        return true;
    }

    net::Buffer output;
    if (!handle(request, &output)) {
        return false;
    }
    callback(std::move(output));
    return true;
}

void BrokerHandler::handleProduce(const protocol::ParsedMessage& request,
                                  net::Buffer* output) const {
    if (!verifyPayload<protocol::ProduceRequest>(request)) {
        ProduceResult result;
        result.error_code = ErrorCode::kInvalidRequest;
        appendProduceResponse(output, result);
        return;
    }

    const auto* produce =
        flatbuffers::GetRoot<protocol::ProduceRequest>(request.payload);
    if (produce->topic() == nullptr) {
        ProduceResult result;
        result.error_code = ErrorCode::kInvalidRequest;
        appendProduceResponse(output, result);
        return;
    }

    ProduceResult result = broker_->produce(stringView(produce->topic()),
                                            produce->partition(),
                                            bytesView(produce->key()),
                                            bytesView(produce->payload()));
    appendProduceResponse(output, result);
}

void BrokerHandler::handleFetch(const protocol::ParsedMessage& request,
                                net::Buffer* output) const {
    if (!verifyPayload<protocol::FetchRequest>(request)) {
        BrokerFetchResult result;
        result.error_code = ErrorCode::kInvalidRequest;
        appendFetchResponse(output, result);
        return;
    }

    const auto* fetch =
        flatbuffers::GetRoot<protocol::FetchRequest>(request.payload);
    if (fetch->topic() == nullptr) {
        BrokerFetchResult result;
        result.error_code = ErrorCode::kInvalidRequest;
        appendFetchResponse(output, result);
        return;
    }

    BrokerFetchResult result =
        broker_->fetchForGroup(stringView(fetch->group()), stringView(fetch->topic()),
                               fetch->partition(), fetch->start_offset(),
                               fetch->max_bytes());
    appendFetchResponse(output, result);
}

void BrokerHandler::handleMetadata(const protocol::ParsedMessage& request,
                                   net::Buffer* output) const {
    if (!verifyPayload<protocol::MetadataRequest>(request)) {
        MetadataResult result;
        result.success = false;
        result.error_code = ErrorCode::kInvalidRequest;
        appendMetadataResponse(output, result);
        return;
    }

    const auto* metadata =
        flatbuffers::GetRoot<protocol::MetadataRequest>(request.payload);
    MetadataResult result = broker_->metadata(stringView(metadata->topic()));
    appendMetadataResponse(output, result);
}

void BrokerHandler::handleOffsetCommit(const protocol::ParsedMessage& request,
                                       net::Buffer* output) const {
    if (!verifyPayload<protocol::OffsetCommitRequest>(request)) {
        OffsetResult result;
        result.error_code = ErrorCode::kInvalidRequest;
        appendOffsetCommitResponse(output, result);
        return;
    }

    const auto* commit =
        flatbuffers::GetRoot<protocol::OffsetCommitRequest>(request.payload);
    if (commit->group() == nullptr || commit->topic() == nullptr) {
        OffsetResult result;
        result.error_code = ErrorCode::kInvalidRequest;
        appendOffsetCommitResponse(output, result);
        return;
    }

    OffsetResult result =
        broker_->commitOffset(stringView(commit->group()),
                              stringView(commit->topic()), commit->partition(),
                              commit->offset());
    appendOffsetCommitResponse(output, result);
}

void BrokerHandler::handleOffsetFetch(const protocol::ParsedMessage& request,
                                      net::Buffer* output) const {
    if (!verifyPayload<protocol::OffsetFetchRequest>(request)) {
        OffsetResult result;
        result.error_code = ErrorCode::kInvalidRequest;
        appendOffsetFetchResponse(output, result);
        return;
    }

    const auto* fetch =
        flatbuffers::GetRoot<protocol::OffsetFetchRequest>(request.payload);
    if (fetch->group() == nullptr || fetch->topic() == nullptr) {
        OffsetResult result;
        result.error_code = ErrorCode::kInvalidRequest;
        appendOffsetFetchResponse(output, result);
        return;
    }

    OffsetResult result =
        broker_->fetchOffset(stringView(fetch->group()), stringView(fetch->topic()),
                             fetch->partition());
    appendOffsetFetchResponse(output, result);
}

void BrokerHandler::handleFetchAsync(const protocol::ParsedMessage& request,
                                     ResponseCallback callback) const {
    if (!verifyPayload<protocol::FetchRequest>(request)) {
        BrokerFetchResult result;
        result.error_code = ErrorCode::kInvalidRequest;
        net::Buffer output;
        appendFetchResponse(&output, result);
        callback(std::move(output));
        return;
    }

    const auto* fetch =
        flatbuffers::GetRoot<protocol::FetchRequest>(request.payload);
    if (fetch->topic() == nullptr) {
        BrokerFetchResult result;
        result.error_code = ErrorCode::kInvalidRequest;
        net::Buffer output;
        appendFetchResponse(&output, result);
        callback(std::move(output));
        return;
    }

    std::string group(stringView(fetch->group()));
    std::string topic(stringView(fetch->topic()));
    const int32_t partition = fetch->partition();
    const int64_t start_offset = fetch->start_offset();
    const int32_t max_bytes = fetch->max_bytes();
    const int32_t max_wait_ms = fetch->max_wait_ms();

    broker_->fetchOrWait(
        std::move(group), std::move(topic), partition, start_offset, max_bytes,
        max_wait_ms,
        [callback = std::move(callback)](BrokerFetchResult result) mutable {
            net::Buffer output;
            appendFetchResponse(&output, result);
            callback(std::move(output));
        });
}

}  // namespace tinymq::broker
