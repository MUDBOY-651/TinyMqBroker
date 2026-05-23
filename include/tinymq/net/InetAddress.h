#pragma once

#include <netinet/in.h>

#include <cstdint>
#include <string>

namespace tinymq::net {

class InetAddress {
public:
    explicit InetAddress(uint16_t port = 0, bool loopback_only = false);
    InetAddress(std::string ip, uint16_t port);
    explicit InetAddress(const sockaddr_in& addr);

    const sockaddr_in* getSockAddr() const;
    void setSockAddr(const sockaddr_in& addr);

    std::string toIp() const;
    uint16_t toPort() const;
    std::string toIpPort() const;

private:
    sockaddr_in addr_{};
};

}  // namespace tinymq::net
