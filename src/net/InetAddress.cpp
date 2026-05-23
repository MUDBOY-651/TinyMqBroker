#include "tinymq/net/InetAddress.h"

#include <arpa/inet.h>

#include <cstring>
#include <stdexcept>

namespace tinymq::net {

InetAddress::InetAddress(uint16_t port, bool loopback_only) {
    std::memset(&addr_, 0, sizeof addr_);
    addr_.sin_family = AF_INET;
    addr_.sin_addr.s_addr =
        htonl(loopback_only ? INADDR_LOOPBACK : INADDR_ANY);
    addr_.sin_port = htons(port);
}

InetAddress::InetAddress(std::string ip, uint16_t port) {
    std::memset(&addr_, 0, sizeof addr_);
    addr_.sin_family = AF_INET;
    if (::inet_pton(AF_INET, ip.c_str(), &addr_.sin_addr) <= 0) {
        throw std::runtime_error("invalid IPv4 address: " + ip);
    }
    addr_.sin_port = htons(port);
}

InetAddress::InetAddress(const sockaddr_in& addr) : addr_(addr) {}

const sockaddr_in* InetAddress::getSockAddr() const {
    return &addr_;
}

void InetAddress::setSockAddr(const sockaddr_in& addr) {
    addr_ = addr;
}

std::string InetAddress::toIp() const {
    char buf[INET_ADDRSTRLEN] = {};
    const char* result = ::inet_ntop(AF_INET, &addr_.sin_addr, buf, sizeof buf);
    return result != nullptr ? std::string(result) : std::string();
}

uint16_t InetAddress::toPort() const {
    return ntohs(addr_.sin_port);
}

std::string InetAddress::toIpPort() const {
    return toIp() + ":" + std::to_string(toPort());
}

}  // namespace tinymq::net
