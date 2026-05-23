#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/net/InetAddress.h"

namespace tinymq::net {

class Socket : private tinymq::NonCopyable {
public:
    explicit Socket(int fd);
    ~Socket();

    int fd() const;

    void bindAddress(const InetAddress& local_addr);
    void listen();
    int accept(InetAddress* peer_addr);
    void shutdownWrite();

    void setTcpNoDelay(bool on);
    void setReuseAddr(bool on);
    void setReusePort(bool on);
    void setKeepAlive(bool on);

private:
    int fd_;
};

int createNonblockingSocketOrDie();
void setNonBlockAndCloseOnExec(int fd);

}  // namespace tinymq::net
