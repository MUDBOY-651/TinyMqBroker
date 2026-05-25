#pragma once

#include "tinymq/broker/Broker.h"
#include "tinymq/net/Buffer.h"
#include "tinymq/protocol/Codec.h"

#include <functional>

namespace tinymq::broker {

class BrokerHandler {
public:
    using ResponseCallback = std::function<void(net::Buffer)>;

    explicit BrokerHandler(Broker* broker);

    // Returns false when the frame is not a broker request type.
    bool handle(const protocol::ParsedMessage& request, net::Buffer* output) const;
    bool handleAsync(const protocol::ParsedMessage& request,
                     ResponseCallback callback) const;

private:
    void handleProduce(const protocol::ParsedMessage& request,
                       net::Buffer* output) const;
    void handleFetch(const protocol::ParsedMessage& request,
                     net::Buffer* output) const;
    void handleMetadata(const protocol::ParsedMessage& request,
                        net::Buffer* output) const;
    void handleOffsetCommit(const protocol::ParsedMessage& request,
                            net::Buffer* output) const;
    void handleOffsetFetch(const protocol::ParsedMessage& request,
                           net::Buffer* output) const;
    void handleFetchAsync(const protocol::ParsedMessage& request,
                          ResponseCallback callback) const;

    Broker* broker_;
};

}  // namespace tinymq::broker
