#include "tinymq/net/Buffer.h"

#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <cstring>

namespace tinymq::net {

Buffer::Buffer(size_t initial_size)
    : buffer_(initial_size), reader_index_(0), writer_index_(0) {}

size_t Buffer::readableBytes() const {
    return writer_index_ - reader_index_;
}

size_t Buffer::writableBytes() const {
    return buffer_.size() - writer_index_;
}

const char* Buffer::peek() const {
    return begin() + reader_index_;
}

void Buffer::append(const void* data, size_t len) {
    ensureWritableBytes(len);
    const auto* bytes = static_cast<const char*>(data);
    std::copy(bytes, bytes + len, begin() + writer_index_);
    writer_index_ += len;
}

void Buffer::append(std::string_view data) {
    append(data.data(), data.size());
}

void Buffer::retrieve(size_t len) {
    assert(len <= readableBytes());
    if (len < readableBytes()) {
        reader_index_ += len;
    } else {
        retrieveAll();
    }
}

void Buffer::retrieveAll() {
    reader_index_ = 0;
    writer_index_ = 0;
}

std::string Buffer::retrieveAllAsString() {
    std::string result(peek(), readableBytes());
    retrieveAll();
    return result;
}

ssize_t Buffer::readFd(int fd, int* saved_errno) {
    char extra_buf[65536];
    iovec vec[2];
    const size_t writable = writableBytes();
    vec[0].iov_base = begin() + writer_index_;
    vec[0].iov_len = writable;
    vec[1].iov_base = extra_buf;
    vec[1].iov_len = sizeof extra_buf;

    const int iovcnt = writable < sizeof extra_buf ? 2 : 1;
    const ssize_t n = ::readv(fd, vec, iovcnt);
    if (n < 0) {
        *saved_errno = errno;
    } else if (static_cast<size_t>(n) <= writable) {
        writer_index_ += static_cast<size_t>(n);
    } else {
        writer_index_ = buffer_.size();
        append(extra_buf, static_cast<size_t>(n) - writable);
    }
    return n;
}

char* Buffer::begin() {
    return buffer_.data();
}

const char* Buffer::begin() const {
    return buffer_.data();
}

void Buffer::ensureWritableBytes(size_t len) {
    if (writableBytes() < len) {
        makeSpace(len);
    }
}

void Buffer::makeSpace(size_t len) {
    if (writableBytes() + reader_index_ < len) {
        buffer_.resize(writer_index_ + len);
        return;
    }

    const size_t readable = readableBytes();
    std::copy(begin() + reader_index_, begin() + writer_index_, begin());
    reader_index_ = 0;
    writer_index_ = readable;
}

}  // namespace tinymq::net
