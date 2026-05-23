#pragma once

#include "tinymq/base/NonCopyable.h"
#include "tinymq/base/Timestamp.h"

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#if defined(__linux__)
#include <sys/epoll.h>
#elif defined(__APPLE__)
#include <sys/event.h>
#endif

namespace tinymq::net {

class Channel;

class EventLoop : private tinymq::NonCopyable {
public:
    using Functor = std::function<void()>;

    EventLoop();
    ~EventLoop();

    void loop();
    void quit();

    void runInLoop(Functor cb);
    void queueInLoop(Functor cb);

    void updateChannel(Channel* channel);
    void removeChannel(Channel* channel);

    bool isInLoopThread() const;
    void assertInLoopThread() const;

    static EventLoop* getEventLoopOfCurrentThread();

private:
    void abortNotInLoopThread() const;
    void wakeup();
    void handleWakeupRead();
    void doPendingFunctors();

#if defined(__linux__)
    int toNativeEvents(int events) const;
    int fromNativeEvents(uint32_t events) const;
    void updateEpollChannel(Channel* channel);
#elif defined(__APPLE__)
    int fromNativeEvents(const struct kevent& event) const;
    void updateKqueueChannel(Channel* channel);
    void updateKqueueFilter(Channel* channel, int filter, bool enable);
#endif

    using ChannelList = std::vector<Channel*>;

    std::atomic<bool> looping_;
    std::atomic<bool> quit_;
    std::atomic<bool> calling_pending_functors_;
    const std::thread::id thread_id_;

    int poll_fd_;
    int wakeup_read_fd_;
    int wakeup_write_fd_;
    std::unique_ptr<Channel> wakeup_channel_;

    ChannelList active_channels_;
    std::unordered_map<int, Channel*> channels_;
    std::unordered_map<int, int> registered_events_;

    std::mutex mutex_;
    std::vector<Functor> pending_functors_;

#if defined(__linux__)
    std::vector<struct epoll_event> events_;
#elif defined(__APPLE__)
    std::vector<struct kevent> events_;
#endif
};

}  // namespace tinymq::net
