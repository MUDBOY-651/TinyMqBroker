#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/net/EventLoopThread.h"

#include <memory>
#include <vector>

namespace tinymq::net {

class EventLoop;

class EventLoopThreadPool : private tinymq::NonCopyable {
public:
    using ThreadInitCallback = EventLoopThread::ThreadInitCallback;

    explicit EventLoopThreadPool(EventLoop* base_loop);
    ~EventLoopThreadPool();

    void setThreadNum(int num_threads);
    void start(const ThreadInitCallback& cb = ThreadInitCallback{});
    EventLoop* getNextLoop();
    std::vector<EventLoop*> getAllLoops();
    bool started() const;

private:
    EventLoop* base_loop_;
    bool started_;
    int num_threads_;
    size_t next_;
    std::vector<std::unique_ptr<EventLoopThread>> threads_;
    std::vector<EventLoop*> loops_;
};

}  // namespace tinymq::net
