#include "tinymq/net/Buffer.h"

#include <gtest/gtest.h>

#include <string>

TEST(BufferTest, AppendRetrieveAndGrow) {
    tinymq::net::Buffer buffer;
    EXPECT_EQ(buffer.readableBytes(), 0U);
    EXPECT_EQ(buffer.writableBytes(), tinymq::net::Buffer::kInitialSize);

    buffer.append("hello", 5);
    EXPECT_EQ(buffer.readableBytes(), 5U);
    EXPECT_EQ(std::string(buffer.peek(), buffer.readableBytes()), "hello");

    buffer.retrieve(2);
    EXPECT_EQ(buffer.readableBytes(), 3U);
    EXPECT_EQ(std::string(buffer.peek(), buffer.readableBytes()), "llo");

    std::string large(4096, 'a');
    buffer.append(large);
    EXPECT_EQ(buffer.readableBytes(), 4099U);
    EXPECT_EQ(buffer.retrieveAllAsString(), "llo" + large);
    EXPECT_EQ(buffer.readableBytes(), 0U);
}
