#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/net/Channel.h"
#include "tinymq/net/Socket.h"

#include <functional>
#include <memory>

namespace tinymq::net {

class EventLoop;

class Acceptor : private tinymq::NonCopyable {
public:
    using NewConnectionCallback =
        std::function<void(int sockfd, const InetAddress& peer_addr)>;

    Acceptor(EventLoop* loop, const InetAddress& listen_addr);
    ~Acceptor();

    void setNewConnectionCallback(NewConnectionCallback cb);
    void listen();
    bool listening() const;

private:
    void handleRead();

    EventLoop* loop_;
    Socket accept_socket_;
    Channel accept_channel_;
    NewConnectionCallback new_connection_callback_;
    bool listening_;
};

}  // namespace tinymq::net
