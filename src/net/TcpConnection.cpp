#include "tinymq/net/TcpConnection.h"

#include "tinymq/net/EventLoop.h"

#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <utility>

namespace tinymq::net {

namespace {

void defaultConnectionCallback(const TcpConnectionPtr& conn) {
    (void)conn;
}

void defaultMessageCallback(const TcpConnectionPtr& conn,
                            Buffer* buffer,
                            tinymq::Timestamp receive_time) {
    (void)conn;
    (void)receive_time;
    buffer->retrieveAll();
}

}  // namespace

TcpConnection::TcpConnection(EventLoop* loop,
                             std::string name,
                             int sockfd,
                             const InetAddress& local_addr,
                             const InetAddress& peer_addr)
    : loop_(loop),
      name_(std::move(name)),
      state_(State::kConnecting),
      socket_(std::make_unique<Socket>(sockfd)),
      channel_(std::make_unique<Channel>(loop, sockfd)),
      local_addr_(local_addr),
      peer_addr_(peer_addr),
      connection_callback_(defaultConnectionCallback),
      message_callback_(defaultMessageCallback) {
    socket_->setKeepAlive(true);
    channel_->setReadCallback([this] { handleRead(tinymq::now()); });
    channel_->setWriteCallback([this] { handleWrite(); });
    channel_->setCloseCallback([this] { handleClose(); });
    channel_->setErrorCallback([this] { handleError(); });
}

TcpConnection::~TcpConnection() = default;

EventLoop* TcpConnection::getLoop() const {
    return loop_;
}

const std::string& TcpConnection::name() const {
    return name_;
}

const InetAddress& TcpConnection::localAddress() const {
    return local_addr_;
}

const InetAddress& TcpConnection::peerAddress() const {
    return peer_addr_;
}

bool TcpConnection::connected() const {
    return state_ == State::kConnected;
}

void TcpConnection::send(const void* data, size_t len) {
    if (state_ != State::kConnected) {
        return;
    }

    if (loop_->isInLoopThread()) {
        sendInLoop(data, len);
    } else {
        std::string message(static_cast<const char*>(data), len);
        loop_->runInLoop(
            [self = shared_from_this(), message = std::move(message)] {
                self->sendInLoop(message.data(), message.size());
            });
    }
}

void TcpConnection::send(std::string_view message) {
    send(message.data(), message.size());
}

void TcpConnection::send(Buffer* buffer) {
    std::string message = buffer->retrieveAllAsString();
    send(message.data(), message.size());
}

void TcpConnection::shutdown() {
    if (state_ == State::kConnected) {
        setState(State::kDisconnecting);
        loop_->runInLoop([self = shared_from_this()] { self->shutdownInLoop(); });
    }
}

void TcpConnection::forceClose() {
    if (state_ == State::kConnected || state_ == State::kDisconnecting) {
        loop_->queueInLoop([self = shared_from_this()] { self->handleClose(); });
    }
}

void TcpConnection::setConnectionCallback(ConnectionCallback cb) {
    connection_callback_ = std::move(cb);
}

void TcpConnection::setMessageCallback(MessageCallback cb) {
    message_callback_ = std::move(cb);
}

void TcpConnection::setCloseCallback(CloseCallback cb) {
    close_callback_ = std::move(cb);
}

void TcpConnection::connectEstablished() {
    loop_->assertInLoopThread();
    assert(state_ == State::kConnecting);
    setState(State::kConnected);
    channel_->enableReading();
    connection_callback_(shared_from_this());
}

void TcpConnection::connectDestroyed() {
    loop_->assertInLoopThread();
    if (state_ == State::kConnected) {
        setState(State::kDisconnected);
        channel_->disableAll();
        connection_callback_(shared_from_this());
    }
    channel_->remove();
}

void TcpConnection::setState(State state) {
    state_ = state;
}

void TcpConnection::handleRead(tinymq::Timestamp receive_time) {
    loop_->assertInLoopThread();

    int saved_errno = 0;
    ssize_t n = input_buffer_.readFd(channel_->fd(), &saved_errno);
    if (n > 0) {
        message_callback_(shared_from_this(), &input_buffer_, receive_time);
    } else if (n == 0) {
        handleClose();
    } else {
        if (saved_errno != EAGAIN && saved_errno != EWOULDBLOCK) {
            errno = saved_errno;
            std::perror("TcpConnection::handleRead");
            handleError();
        }
    }
}

void TcpConnection::handleWrite() {
    loop_->assertInLoopThread();

    if (!channel_->isWriting()) {
        return;
    }

    ssize_t n = ::write(channel_->fd(), output_buffer_.peek(),
                        output_buffer_.readableBytes());
    if (n > 0) {
        output_buffer_.retrieve(static_cast<size_t>(n));
        if (output_buffer_.readableBytes() == 0) {
            channel_->disableWriting();
            if (state_ == State::kDisconnecting) {
                shutdownInLoop();
            }
        }
        return;
    }

    if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
        std::perror("TcpConnection::handleWrite");
    }
}

void TcpConnection::handleClose() {
    loop_->assertInLoopThread();
    assert(state_ == State::kConnected || state_ == State::kDisconnecting);
    setState(State::kDisconnected);
    channel_->disableAll();

    TcpConnectionPtr guard_this(shared_from_this());
    connection_callback_(guard_this);
    if (close_callback_) {
        close_callback_(guard_this);
    }
}

void TcpConnection::handleError() {
    int err = 0;
    socklen_t len = sizeof err;
    if (::getsockopt(channel_->fd(), SOL_SOCKET, SO_ERROR, &err, &len) < 0) {
        err = errno;
    }
    std::fprintf(stderr, "TcpConnection error on %s: %s\n", name_.c_str(),
                 std::strerror(err));
}

void TcpConnection::sendInLoop(const void* data, size_t len) {
    loop_->assertInLoopThread();

    if (state_ == State::kDisconnected) {
        return;
    }

    size_t remaining = len;
    ssize_t written = 0;
    const auto* bytes = static_cast<const char*>(data);

    if (!channel_->isWriting() && output_buffer_.readableBytes() == 0) {
        written = ::write(channel_->fd(), bytes, len);
        if (written >= 0) {
            remaining = len - static_cast<size_t>(written);
        } else {
            written = 0;
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                std::perror("TcpConnection::sendInLoop");
                return;
            }
        }
    }

    if (remaining > 0) {
        output_buffer_.append(bytes + written, remaining);
        if (!channel_->isWriting()) {
            channel_->enableWriting();
        }
    }
}

void TcpConnection::shutdownInLoop() {
    loop_->assertInLoopThread();
    if (!channel_->isWriting()) {
        socket_->shutdownWrite();
    }
}

}  // namespace tinymq::net
