#include "tinymq/net/TcpServer.h"

#include "tinymq/net/EventLoop.h"
#include "tinymq/net/Socket.h"
#include "tinymq/net/TcpConnection.h"

#include <sys/socket.h>
#include <unistd.h>

#include <cstdio>
#include <utility>

namespace tinymq::net {

namespace {

InetAddress localAddressOf(int sockfd) {
    sockaddr_in local{};
    socklen_t addr_len = sizeof local;
    if (::getsockname(sockfd, reinterpret_cast<sockaddr*>(&local), &addr_len) <
        0) {
        std::perror("getsockname");
    }
    return InetAddress(local);
}

}  // namespace

TcpServer::TcpServer(EventLoop* loop,
                     const InetAddress& listen_addr,
                     std::string name)
    : loop_(loop),
      name_(std::move(name)),
      acceptor_(std::make_unique<Acceptor>(loop, listen_addr)),
      thread_pool_(std::make_shared<EventLoopThreadPool>(loop)),
      started_(false),
      next_conn_id_(1) {
    acceptor_->setNewConnectionCallback(
        [this](int sockfd, const InetAddress& peer_addr) {
            newConnection(sockfd, peer_addr);
        });
}

TcpServer::~TcpServer() {
    loop_->assertInLoopThread();
    for (auto& item : connections_) {
        TcpConnectionPtr conn = item.second;
        item.second.reset();
        conn->getLoop()->runInLoop(
            [conn = std::move(conn)] { conn->connectDestroyed(); });
    }
}

void TcpServer::setConnectionCallback(ConnectionCallback cb) {
    connection_callback_ = std::move(cb);
}

void TcpServer::setMessageCallback(MessageCallback cb) {
    message_callback_ = std::move(cb);
}

void TcpServer::setThreadNum(int num_threads) {
    thread_pool_->setThreadNum(num_threads);
}

void TcpServer::start() {
    if (started_) {
        return;
    }
    started_ = true;
    thread_pool_->start();

    if (!acceptor_->listening()) {
        loop_->runInLoop([this] { acceptor_->listen(); });
    }
}

void TcpServer::newConnection(int sockfd, const InetAddress& peer_addr) {
    loop_->assertInLoopThread();

    EventLoop* io_loop = thread_pool_->getNextLoop();
    std::string conn_name =
        name_ + "#" + std::to_string(next_conn_id_++);

    InetAddress local_addr = localAddressOf(sockfd);
    auto conn = std::make_shared<TcpConnection>(io_loop, conn_name, sockfd,
                                                local_addr, peer_addr);
    connections_[conn_name] = conn;

    if (connection_callback_) {
        conn->setConnectionCallback(connection_callback_);
    }
    if (message_callback_) {
        conn->setMessageCallback(message_callback_);
    }
    conn->setCloseCallback(
        [this](const TcpConnectionPtr& connection) { removeConnection(connection); });

    io_loop->runInLoop([conn] { conn->connectEstablished(); });
}

void TcpServer::removeConnection(const TcpConnectionPtr& conn) {
    loop_->runInLoop([this, conn] { removeConnectionInLoop(conn); });
}

void TcpServer::removeConnectionInLoop(const TcpConnectionPtr& conn) {
    loop_->assertInLoopThread();
    connections_.erase(conn->name());
    EventLoop* io_loop = conn->getLoop();
    io_loop->queueInLoop([conn] { conn->connectDestroyed(); });
}

}  // namespace tinymq::net
