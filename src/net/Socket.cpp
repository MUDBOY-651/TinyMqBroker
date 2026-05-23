#include "tinymq/net/Socket.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>

namespace tinymq::net {

namespace {

void setSocketOption(int fd, int level, int opt_name, bool on) {
    int optval = on ? 1 : 0;
    if (::setsockopt(fd, level, opt_name, &optval, sizeof optval) < 0) {
        std::perror("setsockopt");
    }
}

}  // namespace

Socket::Socket(int fd) : fd_(fd) {}

Socket::~Socket() {
    if (fd_ >= 0) {
        ::close(fd_);
    }
}

int Socket::fd() const {
    return fd_;
}

void Socket::bindAddress(const InetAddress& local_addr) {
    const auto* addr = reinterpret_cast<const sockaddr*>(local_addr.getSockAddr());
    if (::bind(fd_, addr, sizeof(sockaddr_in)) < 0) {
        std::perror("bind");
        std::abort();
    }
}

void Socket::listen() {
    if (::listen(fd_, SOMAXCONN) < 0) {
        std::perror("listen");
        std::abort();
    }
}

int Socket::accept(InetAddress* peer_addr) {
    sockaddr_in addr{};
    socklen_t addr_len = sizeof addr;

#if defined(__linux__)
    int connfd = ::accept4(fd_, reinterpret_cast<sockaddr*>(&addr), &addr_len,
                           SOCK_NONBLOCK | SOCK_CLOEXEC);
#else
    int connfd = ::accept(fd_, reinterpret_cast<sockaddr*>(&addr), &addr_len);
    if (connfd >= 0) {
        setNonBlockAndCloseOnExec(connfd);
    }
#endif

    if (connfd >= 0) {
        peer_addr->setSockAddr(addr);
    }
    return connfd;
}

void Socket::shutdownWrite() {
    if (::shutdown(fd_, SHUT_WR) < 0) {
        std::perror("shutdown");
    }
}

void Socket::setTcpNoDelay(bool on) {
    setSocketOption(fd_, IPPROTO_TCP, TCP_NODELAY, on);
}

void Socket::setReuseAddr(bool on) {
    setSocketOption(fd_, SOL_SOCKET, SO_REUSEADDR, on);
}

void Socket::setReusePort(bool on) {
#ifdef SO_REUSEPORT
    setSocketOption(fd_, SOL_SOCKET, SO_REUSEPORT, on);
#else
    (void)on;
#endif
}

void Socket::setKeepAlive(bool on) {
    setSocketOption(fd_, SOL_SOCKET, SO_KEEPALIVE, on);
}

int createNonblockingSocketOrDie() {
#if defined(__linux__)
    int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
#else
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd >= 0) {
        setNonBlockAndCloseOnExec(fd);
    }
#endif
    if (fd < 0) {
        std::perror("socket");
        std::abort();
    }
    return fd;
}

void setNonBlockAndCloseOnExec(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
        (void)::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }

    flags = ::fcntl(fd, F_GETFD, 0);
    if (flags >= 0) {
        (void)::fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
    }
}

}  // namespace tinymq::net
