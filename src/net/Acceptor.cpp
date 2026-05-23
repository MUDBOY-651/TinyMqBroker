#include "tinymq/net/Acceptor.h"

#include "tinymq/net/EventLoop.h"

#include <unistd.h>

#include <cerrno>
#include <cstdio>

namespace tinymq::net {

Acceptor::Acceptor(EventLoop* loop, const InetAddress& listen_addr)
    : loop_(loop),
      accept_socket_(createNonblockingSocketOrDie()),
      accept_channel_(loop, accept_socket_.fd()),
      listening_(false) {
    accept_socket_.setReuseAddr(true);
    accept_socket_.setReusePort(true);
    accept_socket_.bindAddress(listen_addr);
    accept_channel_.setReadCallback([this] { handleRead(); });
}

Acceptor::~Acceptor() {
    accept_channel_.disableAll();
    accept_channel_.remove();
}

void Acceptor::setNewConnectionCallback(NewConnectionCallback cb) {
    new_connection_callback_ = std::move(cb);
}

void Acceptor::listen() {
    loop_->assertInLoopThread();
    listening_ = true;
    accept_socket_.listen();
    accept_channel_.enableReading();
}

bool Acceptor::listening() const {
    return listening_;
}

void Acceptor::handleRead() {
    loop_->assertInLoopThread();

    while (true) {
        InetAddress peer_addr;
        int connfd = accept_socket_.accept(&peer_addr);
        if (connfd >= 0) {
            if (new_connection_callback_) {
                new_connection_callback_(connfd, peer_addr);
            } else {
                ::close(connfd);
            }
            continue;
        }

        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            break;
        }
        if (errno == EINTR) {
            continue;
        }
        std::perror("accept");
        break;
    }
}

}  // namespace tinymq::net
