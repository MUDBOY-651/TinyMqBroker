#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace tinymq::net {

class Buffer {
public:
    static constexpr size_t kInitialSize = 1024;

    explicit Buffer(size_t initial_size = kInitialSize);

    size_t readableBytes() const;
    size_t writableBytes() const;
    const char* peek() const;

    void append(const void* data, size_t len);
    void append(std::string_view data);
    void retrieve(size_t len);
    void retrieveAll();
    std::string retrieveAllAsString();

    ssize_t readFd(int fd, int* saved_errno);

private:
    char* begin();
    const char* begin() const;
    void ensureWritableBytes(size_t len);
    void makeSpace(size_t len);

    std::vector<char> buffer_;
    size_t reader_index_;
    size_t writer_index_;
};

}  // namespace tinymq::net
