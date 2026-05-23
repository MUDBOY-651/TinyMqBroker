#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/base/Timestamp.h"

#include <functional>

namespace tinymq::net {

class EventLoop;

class Channel : private tinymq::NonCopyable {
public:
    using EventCallback = std::function<void()>;

    static constexpr int kNoneEvent = 0;
    static constexpr int kReadEvent = 1 << 0;
    static constexpr int kWriteEvent = 1 << 1;
    static constexpr int kCloseEvent = 1 << 2;
    static constexpr int kErrorEvent = 1 << 3;

    Channel(EventLoop* loop, int fd);
    ~Channel();

    void handleEvent(tinymq::Timestamp receive_time);

    void setReadCallback(EventCallback cb);
    void setWriteCallback(EventCallback cb);
    void setCloseCallback(EventCallback cb);
    void setErrorCallback(EventCallback cb);

    void enableReading();
    void enableWriting();
    void disableWriting();
    void disableAll();
    void remove();

    int fd() const;
    int events() const;
    void setRevents(int revents);
    int index() const;
    void setIndex(int index);
    bool isNoneEvent() const;
    bool isWriting() const;
    EventLoop* ownerLoop() const;

private:
    void update();

    EventLoop* loop_;
    const int fd_;
    int events_;
    int revents_;
    int index_;

    EventCallback read_callback_;
    EventCallback write_callback_;
    EventCallback close_callback_;
    EventCallback error_callback_;
};

}  // namespace tinymq::net
