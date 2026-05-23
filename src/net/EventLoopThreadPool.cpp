#include "tinymq/net/EventLoopThreadPool.h"

#include "tinymq/net/EventLoop.h"

#include <cassert>

namespace tinymq::net {

EventLoopThreadPool::EventLoopThreadPool(EventLoop* base_loop)
    : base_loop_(base_loop),
      started_(false),
      num_threads_(0),
      next_(0) {}

EventLoopThreadPool::~EventLoopThreadPool() = default;

void EventLoopThreadPool::setThreadNum(int num_threads) {
    assert(num_threads >= 0);
    num_threads_ = num_threads;
}

void EventLoopThreadPool::start(const ThreadInitCallback& cb) {
    assert(!started_);
    base_loop_->assertInLoopThread();
    started_ = true;

    for (int i = 0; i < num_threads_; ++i) {
        auto thread = std::make_unique<EventLoopThread>(cb);
        EventLoop* loop = thread->startLoop();
        threads_.push_back(std::move(thread));
        loops_.push_back(loop);
    }

    if (num_threads_ == 0 && cb) {
        cb(base_loop_);
    }
}

EventLoop* EventLoopThreadPool::getNextLoop() {
    base_loop_->assertInLoopThread();

    EventLoop* loop = base_loop_;
    if (!loops_.empty()) {
        loop = loops_[next_];
        ++next_;
        if (next_ >= loops_.size()) {
            next_ = 0;
        }
    }
    return loop;
}

std::vector<EventLoop*> EventLoopThreadPool::getAllLoops() {
    base_loop_->assertInLoopThread();
    if (loops_.empty()) {
        return {base_loop_};
    }
    return loops_;
}

bool EventLoopThreadPool::started() const {
    return started_;
}

}  // namespace tinymq::net
