#pragma once

#include "tinymq/base/NonCopyable.h"

#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>

namespace tinymq::net {

class EventLoop;

class EventLoopThread : private tinymq::NonCopyable {
public:
    using ThreadInitCallback = std::function<void(EventLoop*)>;

    explicit EventLoopThread(ThreadInitCallback cb = ThreadInitCallback{});
    ~EventLoopThread();

    EventLoop* startLoop();

private:
    void threadFunc();

    EventLoop* loop_;
    bool exiting_;
    ThreadInitCallback callback_;
    std::thread thread_;
    std::mutex mutex_;
    std::condition_variable cond_;
};

}  // namespace tinymq::net
