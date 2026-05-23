#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/net/Acceptor.h"
#include "tinymq/net/Callbacks.h"
#include "tinymq/net/EventLoopThreadPool.h"
#include "tinymq/net/InetAddress.h"

#include <map>
#include <memory>
#include <string>

namespace tinymq::net {

class EventLoop;

class TcpServer : private tinymq::NonCopyable {
public:
    TcpServer(EventLoop* loop, const InetAddress& listen_addr, std::string name);
    ~TcpServer();

    void setConnectionCallback(ConnectionCallback cb);
    void setMessageCallback(MessageCallback cb);
    void setThreadNum(int num_threads);
    void start();

private:
    void newConnection(int sockfd, const InetAddress& peer_addr);
    void removeConnection(const TcpConnectionPtr& conn);
    void removeConnectionInLoop(const TcpConnectionPtr& conn);

    EventLoop* loop_;
    const std::string name_;
    std::unique_ptr<Acceptor> acceptor_;
    std::shared_ptr<EventLoopThreadPool> thread_pool_;
    ConnectionCallback connection_callback_;
    MessageCallback message_callback_;
    bool started_;
    int next_conn_id_;
    std::map<std::string, TcpConnectionPtr> connections_;
};

}  // namespace tinymq::net
