#include "tinymq/net/Buffer.h"

#include <cassert>
#include <string>

int main() {
    tinymq::net::Buffer buffer;
    assert(buffer.readableBytes() == 0);
    assert(buffer.writableBytes() == tinymq::net::Buffer::kInitialSize);

    buffer.append("hello", 5);
    assert(buffer.readableBytes() == 5);
    assert(std::string(buffer.peek(), buffer.readableBytes()) == "hello");

    buffer.retrieve(2);
    assert(buffer.readableBytes() == 3);
    assert(std::string(buffer.peek(), buffer.readableBytes()) == "llo");

    std::string large(4096, 'a');
    buffer.append(large);
    assert(buffer.readableBytes() == 4099);
    assert(buffer.retrieveAllAsString() == "llo" + large);
    assert(buffer.readableBytes() == 0);
}
