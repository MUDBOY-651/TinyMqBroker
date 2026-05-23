#include "tinymq/net/Channel.h"

#include "tinymq/net/EventLoop.h"

#include <cassert>

namespace tinymq::net {

Channel::Channel(EventLoop* loop, int fd)
    : loop_(loop),
      fd_(fd),
      events_(kNoneEvent),
      revents_(kNoneEvent),
      index_(-1) {}

Channel::~Channel() = default;

void Channel::handleEvent(tinymq::Timestamp receive_time) {
    (void)receive_time;

    if ((revents_ & kErrorEvent) != 0 && error_callback_) {
        error_callback_();
    }

    if ((revents_ & kCloseEvent) != 0 && (revents_ & kReadEvent) == 0 &&
        close_callback_) {
        close_callback_();
    }

    if ((revents_ & kReadEvent) != 0 && read_callback_) {
        read_callback_();
    }

    if ((revents_ & kWriteEvent) != 0 && write_callback_) {
        write_callback_();
    }
}

void Channel::setReadCallback(EventCallback cb) {
    read_callback_ = std::move(cb);
}

void Channel::setWriteCallback(EventCallback cb) {
    write_callback_ = std::move(cb);
}

void Channel::setCloseCallback(EventCallback cb) {
    close_callback_ = std::move(cb);
}

void Channel::setErrorCallback(EventCallback cb) {
    error_callback_ = std::move(cb);
}

void Channel::enableReading() {
    events_ |= kReadEvent;
    update();
}

void Channel::enableWriting() {
    events_ |= kWriteEvent;
    update();
}

void Channel::disableWriting() {
    events_ &= ~kWriteEvent;
    update();
}

void Channel::disableAll() {
    events_ = kNoneEvent;
    update();
}

void Channel::remove() {
    assert(isNoneEvent());
    loop_->removeChannel(this);
}

int Channel::fd() const {
    return fd_;
}

int Channel::events() const {
    return events_;
}

void Channel::setRevents(int revents) {
    revents_ = revents;
}

int Channel::index() const {
    return index_;
}

void Channel::setIndex(int index) {
    index_ = index;
}

bool Channel::isNoneEvent() const {
    return events_ == kNoneEvent;
}

bool Channel::isWriting() const {
    return (events_ & kWriteEvent) != 0;
}

EventLoop* Channel::ownerLoop() const {
    return loop_;
}

void Channel::update() {
    loop_->updateChannel(this);
}

}  // namespace tinymq::net
