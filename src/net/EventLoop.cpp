#include "tinymq/net/EventLoop.h"

#include "tinymq/net/Channel.h"

#include <fcntl.h>
#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <utility>

#if defined(__linux__)
#include <sys/eventfd.h>
#endif

namespace tinymq::net {

namespace {

thread_local EventLoop* t_loop_in_this_thread = nullptr;

int createPollFdOrDie() {
#if defined(__linux__)
    int fd = ::epoll_create1(EPOLL_CLOEXEC);
#elif defined(__APPLE__)
    int fd = ::kqueue();
    if (fd >= 0) {
        int flags = ::fcntl(fd, F_GETFD, 0);
        if (flags >= 0) {
            (void)::fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
        }
    }
#endif
    if (fd < 0) {
        std::perror("create poll fd");
        std::abort();
    }
    return fd;
}

void setNonBlockingAndCloseOnExec(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
        (void)::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }

    flags = ::fcntl(fd, F_GETFD, 0);
    if (flags >= 0) {
        (void)::fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
    }
}

std::pair<int, int> createWakeupFdsOrDie() {
#if defined(__linux__)
    int fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (fd < 0) {
        std::perror("eventfd");
        std::abort();
    }
    return {fd, fd};
#else
    int fds[2];
    if (::pipe(fds) < 0) {
        std::perror("pipe");
        std::abort();
    }
    setNonBlockingAndCloseOnExec(fds[0]);
    setNonBlockingAndCloseOnExec(fds[1]);
    return {fds[0], fds[1]};
#endif
}

}  // namespace

EventLoop::EventLoop()
    : looping_(false),
      quit_(false),
      calling_pending_functors_(false),
      thread_id_(std::this_thread::get_id()),
      poll_fd_(createPollFdOrDie()),
      wakeup_read_fd_(-1),
      wakeup_write_fd_(-1),
      events_(64) {
    if (t_loop_in_this_thread != nullptr) {
        std::fprintf(stderr, "one EventLoop already exists in this thread\n");
        std::abort();
    }
    t_loop_in_this_thread = this;

    auto wakeup_fds = createWakeupFdsOrDie();
    wakeup_read_fd_ = wakeup_fds.first;
    wakeup_write_fd_ = wakeup_fds.second;

    wakeup_channel_ = std::make_unique<Channel>(this, wakeup_read_fd_);
    wakeup_channel_->setReadCallback([this] { handleWakeupRead(); });
    wakeup_channel_->enableReading();
}

EventLoop::~EventLoop() {
    wakeup_channel_->disableAll();
    wakeup_channel_->remove();
    ::close(wakeup_read_fd_);
    if (wakeup_write_fd_ != wakeup_read_fd_) {
        ::close(wakeup_write_fd_);
    }
    ::close(poll_fd_);
    t_loop_in_this_thread = nullptr;
}

void EventLoop::loop() {
    assert(!looping_);
    assertInLoopThread();

    looping_ = true;
    quit_ = false;

    while (!quit_) {
        active_channels_.clear();

#if defined(__linux__)
        int num_events = ::epoll_wait(poll_fd_, events_.data(),
                                      static_cast<int>(events_.size()), 10000);
        if (num_events < 0) {
            if (errno != EINTR) {
                std::perror("epoll_wait");
            }
        } else {
            for (int i = 0; i < num_events; ++i) {
                auto* channel = static_cast<Channel*>(events_[i].data.ptr);
                channel->setRevents(fromNativeEvents(events_[i].events));
                active_channels_.push_back(channel);
            }
            if (static_cast<size_t>(num_events) == events_.size()) {
                events_.resize(events_.size() * 2);
            }
        }
#elif defined(__APPLE__)
        timespec timeout{10, 0};
        int num_events = ::kevent(poll_fd_, nullptr, 0, events_.data(),
                                  static_cast<int>(events_.size()), &timeout);
        if (num_events < 0) {
            if (errno != EINTR) {
                std::perror("kevent");
            }
        } else {
            for (int i = 0; i < num_events; ++i) {
                const size_t idx = static_cast<size_t>(i);
                auto* channel = static_cast<Channel*>(events_[idx].udata);
                if (channel == nullptr) {
                    continue;
                }
                channel->setRevents(fromNativeEvents(events_[idx]));
                active_channels_.push_back(channel);
            }
            if (static_cast<size_t>(num_events) == events_.size()) {
                events_.resize(events_.size() * 2);
            }
        }
#endif

        const auto receive_time = tinymq::now();
        for (Channel* channel : active_channels_) {
            channel->handleEvent(receive_time);
        }

        doPendingFunctors();
    }

    looping_ = false;
}

void EventLoop::quit() {
    quit_ = true;
    if (!isInLoopThread()) {
        wakeup();
    }
}

void EventLoop::runInLoop(Functor cb) {
    if (isInLoopThread()) {
        cb();
    } else {
        queueInLoop(std::move(cb));
    }
}

void EventLoop::queueInLoop(Functor cb) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        pending_functors_.push_back(std::move(cb));
    }

    if (!isInLoopThread() || calling_pending_functors_) {
        wakeup();
    }
}

void EventLoop::updateChannel(Channel* channel) {
    assert(channel->ownerLoop() == this);
    assertInLoopThread();

#if defined(__linux__)
    updateEpollChannel(channel);
#elif defined(__APPLE__)
    updateKqueueChannel(channel);
#endif
}

void EventLoop::removeChannel(Channel* channel) {
    assert(channel->ownerLoop() == this);
    assertInLoopThread();

    const int fd = channel->fd();
    channels_.erase(fd);
    registered_events_.erase(fd);

#if defined(__linux__)
    if (channel->index() == 1) {
        if (::epoll_ctl(poll_fd_, EPOLL_CTL_DEL, fd, nullptr) < 0) {
            std::perror("epoll_ctl del");
        }
    }
#elif defined(__APPLE__)
    updateKqueueFilter(channel, EVFILT_READ, false);
    updateKqueueFilter(channel, EVFILT_WRITE, false);
#endif

    channel->setIndex(-1);
}

bool EventLoop::isInLoopThread() const {
    return thread_id_ == std::this_thread::get_id();
}

void EventLoop::assertInLoopThread() const {
    if (!isInLoopThread()) {
        abortNotInLoopThread();
    }
}

EventLoop* EventLoop::getEventLoopOfCurrentThread() {
    return t_loop_in_this_thread;
}

void EventLoop::abortNotInLoopThread() const {
    std::fprintf(stderr, "EventLoop used from a different thread\n");
    std::abort();
}

void EventLoop::wakeup() {
#if defined(__linux__)
    uint64_t one = 1;
    ssize_t n = ::write(wakeup_write_fd_, &one, sizeof one);
    if (n != static_cast<ssize_t>(sizeof one) && errno != EAGAIN) {
        std::perror("eventfd write");
    }
#else
    uint8_t one = 1;
    ssize_t n = ::write(wakeup_write_fd_, &one, sizeof one);
    if (n != static_cast<ssize_t>(sizeof one) && errno != EAGAIN) {
        std::perror("pipe write");
    }
#endif
}

void EventLoop::handleWakeupRead() {
#if defined(__linux__)
    uint64_t one = 0;
    ssize_t n = ::read(wakeup_read_fd_, &one, sizeof one);
    if (n != static_cast<ssize_t>(sizeof one) && errno != EAGAIN) {
        std::perror("eventfd read");
    }
#else
    uint8_t buf[64];
    while (true) {
        ssize_t n = ::read(wakeup_read_fd_, buf, sizeof buf);
        if (n < 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                std::perror("pipe read");
            }
            break;
        }
        if (n == 0 || n < static_cast<ssize_t>(sizeof buf)) {
            break;
        }
    }
#endif
}

void EventLoop::doPendingFunctors() {
    std::vector<Functor> functors;
    calling_pending_functors_ = true;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        functors.swap(pending_functors_);
    }

    for (const Functor& functor : functors) {
        functor();
    }

    calling_pending_functors_ = false;
}

#if defined(__linux__)

int EventLoop::toNativeEvents(int events) const {
    int native_events = 0;
    if ((events & Channel::kReadEvent) != 0) {
        native_events |= EPOLLIN | EPOLLPRI;
    }
    if ((events & Channel::kWriteEvent) != 0) {
        native_events |= EPOLLOUT;
    }
    return native_events;
}

int EventLoop::fromNativeEvents(uint32_t events) const {
    int revents = Channel::kNoneEvent;
    if ((events & (EPOLLIN | EPOLLPRI)) != 0) {
        revents |= Channel::kReadEvent;
    }
    if ((events & EPOLLOUT) != 0) {
        revents |= Channel::kWriteEvent;
    }
    if ((events & (EPOLLHUP | EPOLLRDHUP)) != 0) {
        revents |= Channel::kCloseEvent;
    }
    if ((events & EPOLLERR) != 0) {
        revents |= Channel::kErrorEvent;
    }
    return revents;
}

void EventLoop::updateEpollChannel(Channel* channel) {
    const int fd = channel->fd();
    epoll_event event{};
    event.events = static_cast<uint32_t>(toNativeEvents(channel->events()));
    event.data.ptr = channel;

    if (channel->index() == -1 || channel->index() == 2) {
        if (channel->isNoneEvent()) {
            return;
        }
        channels_[fd] = channel;
        if (::epoll_ctl(poll_fd_, EPOLL_CTL_ADD, fd, &event) < 0) {
            std::perror("epoll_ctl add");
        } else {
            channel->setIndex(1);
        }
        return;
    }

    if (channel->isNoneEvent()) {
        if (::epoll_ctl(poll_fd_, EPOLL_CTL_DEL, fd, nullptr) < 0) {
            std::perror("epoll_ctl del");
        } else {
            channel->setIndex(2);
        }
    } else {
        if (::epoll_ctl(poll_fd_, EPOLL_CTL_MOD, fd, &event) < 0) {
            std::perror("epoll_ctl mod");
        }
    }
}

#elif defined(__APPLE__)

int EventLoop::fromNativeEvents(const struct kevent& event) const {
    int revents = Channel::kNoneEvent;
    if ((event.flags & EV_ERROR) != 0) {
        revents |= Channel::kErrorEvent;
    }
    if ((event.flags & EV_EOF) != 0) {
        revents |= Channel::kCloseEvent;
    }
    if (event.filter == EVFILT_READ) {
        revents |= Channel::kReadEvent;
    }
    if (event.filter == EVFILT_WRITE) {
        revents |= Channel::kWriteEvent;
    }
    return revents;
}

void EventLoop::updateKqueueChannel(Channel* channel) {
    const int fd = channel->fd();
    const int old_events = registered_events_[fd];
    const int new_events = channel->events();

    if ((old_events & Channel::kReadEvent) !=
        (new_events & Channel::kReadEvent)) {
        updateKqueueFilter(channel, EVFILT_READ,
                           (new_events & Channel::kReadEvent) != 0);
    }
    if ((old_events & Channel::kWriteEvent) !=
        (new_events & Channel::kWriteEvent)) {
        updateKqueueFilter(channel, EVFILT_WRITE,
                           (new_events & Channel::kWriteEvent) != 0);
    }

    if (new_events == Channel::kNoneEvent) {
        channel->setIndex(2);
        registered_events_.erase(fd);
    } else {
        channel->setIndex(1);
        channels_[fd] = channel;
        registered_events_[fd] = new_events;
    }
}

void EventLoop::updateKqueueFilter(Channel* channel, int filter, bool enable) {
    struct kevent event {};
    EV_SET(&event, channel->fd(), filter, enable ? EV_ADD | EV_ENABLE : EV_DELETE,
           0, 0, enable ? channel : nullptr);
    if (::kevent(poll_fd_, &event, 1, nullptr, 0, nullptr) < 0) {
        if (!(errno == ENOENT && !enable)) {
            std::perror("kevent update");
        }
    }
}

#endif

}  // namespace tinymq::net
