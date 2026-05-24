#pragma once

#include "tinymq/broker/Broker.h"
#include "tinymq/net/Buffer.h"
#include "tinymq/protocol/Codec.h"

namespace tinymq::broker {

class BrokerHandler {
public:
    explicit BrokerHandler(Broker* broker);

    // Returns false when the frame is not a broker request type.
    bool handle(const protocol::ParsedMessage& request, net::Buffer* output) const;

private:
    void handleProduce(const protocol::ParsedMessage& request,
                       net::Buffer* output) const;
    void handleFetch(const protocol::ParsedMessage& request,
                     net::Buffer* output) const;
    void handleMetadata(const protocol::ParsedMessage& request,
                        net::Buffer* output) const;

    Broker* broker_;
};

}  // namespace tinymq::broker
