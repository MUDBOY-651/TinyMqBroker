#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/net/Buffer.h"
#include "tinymq/net/Callbacks.h"
#include "tinymq/net/Channel.h"
#include "tinymq/net/InetAddress.h"
#include "tinymq/net/Socket.h"

#include <memory>
#include <string>

namespace tinymq::net {

class EventLoop;

class TcpConnection : public std::enable_shared_from_this<TcpConnection>,
                      private tinymq::NonCopyable {
public:
    TcpConnection(EventLoop* loop,
                  std::string name,
                  int sockfd,
                  const InetAddress& local_addr,
                  const InetAddress& peer_addr);
    ~TcpConnection();

    EventLoop* getLoop() const;
    const std::string& name() const;
    const InetAddress& localAddress() const;
    const InetAddress& peerAddress() const;
    bool connected() const;

    void send(const void* data, size_t len);
    void send(std::string_view message);
    void send(Buffer* buffer);
    void shutdown();
    void forceClose();

    void setConnectionCallback(ConnectionCallback cb);
    void setMessageCallback(MessageCallback cb);
    void setCloseCallback(CloseCallback cb);

    void connectEstablished();
    void connectDestroyed();

private:
    enum class State { kConnecting, kConnected, kDisconnecting, kDisconnected };

    void setState(State state);
    void handleRead(tinymq::Timestamp receive_time);
    void handleWrite();
    void handleClose();
    void handleError();
    void sendInLoop(const void* data, size_t len);
    void shutdownInLoop();

    EventLoop* loop_;
    const std::string name_;
    State state_;
    std::unique_ptr<Socket> socket_;
    std::unique_ptr<Channel> channel_;
    const InetAddress local_addr_;
    const InetAddress peer_addr_;
    ConnectionCallback connection_callback_;
    MessageCallback message_callback_;
    CloseCallback close_callback_;
    Buffer input_buffer_;
    Buffer output_buffer_;
};

}  // namespace tinymq::net
