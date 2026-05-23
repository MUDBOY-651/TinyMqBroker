#include "tinymq/net/Buffer.h"
#include "tinymq/net/EventLoop.h"
#include "tinymq/net/InetAddress.h"
#include "tinymq/net/TcpConnection.h"
#include "tinymq/net/TcpServer.h"

#include <cstdlib>
#include <iostream>
#include <mutex>
#include <string>

namespace {

int getIntArg(int argc, char* argv[], const std::string& name, int fallback) {
    for (int i = 1; i + 1 < argc; ++i) {
        if (argv[i] == name) {
            return std::atoi(argv[i + 1]);
        }
    }
    return fallback;
}

bool getBoolArg(int argc, char* argv[], const std::string& name) {
    for (int i = 1; i < argc; ++i) {
        if (argv[i] == name) {
            return true;
        }
    }
    return false;
}

}  // namespace

int main(int argc, char* argv[]) {
    const int port = getIntArg(argc, argv, "--port", 8080);
    const int threads = getIntArg(argc, argv, "--threads", 0);
    const bool quiet = getBoolArg(argc, argv, "--quiet");

    tinymq::net::EventLoop loop;
    tinymq::net::InetAddress listen_addr(static_cast<uint16_t>(port));
    tinymq::net::TcpServer server(&loop, listen_addr, "EchoServer");
    server.setThreadNum(threads);

    server.setConnectionCallback([quiet](const tinymq::net::TcpConnectionPtr& conn) {
        if (quiet) {
            return;
        }
        static std::mutex cout_mutex;
        std::lock_guard<std::mutex> lock(cout_mutex);
        std::cout << (conn->connected() ? "UP   " : "DOWN ") << conn->name()
                  << " " << conn->peerAddress().toIpPort() << std::endl;
    });

    server.setMessageCallback(
        [](const tinymq::net::TcpConnectionPtr& conn,
           tinymq::net::Buffer* buffer,
           tinymq::Timestamp receive_time) {
            (void)receive_time;
            conn->send(buffer);
        });

    server.start();
    std::cout << "echo_server listening on 0.0.0.0:" << port
              << " with io_threads=" << threads << std::endl;
    loop.loop();
}
