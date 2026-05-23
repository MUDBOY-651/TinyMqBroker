#pragma once

#include "tinymq/base/Timestamp.h"

#include <functional>
#include <memory>

namespace tinymq::net {

class Buffer;
class TcpConnection;

using TcpConnectionPtr = std::shared_ptr<TcpConnection>;
using ConnectionCallback = std::function<void(const TcpConnectionPtr&)>;
using MessageCallback =
    std::function<void(const TcpConnectionPtr&, Buffer*, tinymq::Timestamp)>;
using CloseCallback = std::function<void(const TcpConnectionPtr&)>;

}  // namespace tinymq::net
