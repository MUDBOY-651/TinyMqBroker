#include "tinymq/broker/Broker.h"
#include "tinymq/broker/BrokerHandler.h"
#include "tinymq/net/Buffer.h"
#include "tinymq/net/EventLoop.h"
#include "tinymq/net/InetAddress.h"
#include "tinymq/net/TcpConnection.h"
#include "tinymq/net/TcpServer.h"
#include "tinymq/protocol/Codec.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <filesystem>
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

std::string getStringArg(int argc,
                         char* argv[],
                         const std::string& name,
                         std::string fallback) {
    for (int i = 1; i + 1 < argc; ++i) {
        if (argv[i] == name) {
            return argv[i + 1];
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

void logLine(const std::string& line) {
    static std::mutex cout_mutex;
    std::lock_guard<std::mutex> lock(cout_mutex);
    std::cout << line << std::endl;
}

}  // namespace

int main(int argc, char* argv[]) {
    const int port = getIntArg(argc, argv, "--port", 9092);
    const int threads = getIntArg(argc, argv, "--threads", 0);
    const int partitions = getIntArg(argc, argv, "--partitions", 3);
    const int segment_max_bytes =
        getIntArg(argc, argv, "--segment-max-bytes", 64 * 1024 * 1024);
    const int append_batch_max_records =
        getIntArg(argc, argv, "--append-batch-max-records", 64);
    const int append_batch_linger_us =
        getIntArg(argc, argv, "--append-batch-linger-us", 0);
    const bool quiet = getBoolArg(argc, argv, "--quiet");
    const std::string data_dir = getStringArg(argc, argv, "--data-dir", "data");

    tinymq::broker::BrokerOptions broker_options;
    broker_options.data_dir = std::filesystem::path(data_dir);
    broker_options.default_partitions = partitions;
    broker_options.segment_max_bytes = static_cast<size_t>(segment_max_bytes);
    broker_options.append_batch_max_records =
        static_cast<size_t>(append_batch_max_records);
    broker_options.append_batch_linger =
        std::chrono::microseconds(append_batch_linger_us);

    tinymq::broker::Broker broker(broker_options);
    tinymq::broker::BrokerHandler handler(&broker);

    tinymq::net::EventLoop loop;
    tinymq::net::InetAddress listen_addr(static_cast<uint16_t>(port));
    tinymq::net::TcpServer server(&loop, listen_addr, "TinyMqBroker");
    server.setThreadNum(threads);

    server.setConnectionCallback([quiet](const tinymq::net::TcpConnectionPtr& conn) {
        if (quiet) {
            return;
        }
        logLine(std::string(conn->connected() ? "UP   " : "DOWN ") +
                conn->name() + " " + conn->peerAddress().toIpPort());
    });

    server.setMessageCallback(
        [&handler, quiet](const tinymq::net::TcpConnectionPtr& conn,
                          tinymq::net::Buffer* buffer,
                          tinymq::Timestamp receive_time) {
            (void)receive_time;

            try {
                while (true) {
                    auto request = tinymq::protocol::Codec::tryParse(buffer);
                    if (request == nullptr) {
                        break;
                    }

                    if (!handler.handleAsync(
                            *request,
                            [conn](tinymq::net::Buffer response) {
                                if (response.readableBytes() > 0) {
                                    conn->send(&response);
                                }
                            })) {
                        if (!quiet) {
                            logLine("closing " + conn->name() +
                                    ": unsupported broker frame type");
                        }
                        conn->forceClose();
                        break;
                    }
                }
            } catch (const std::exception& ex) {
                if (!quiet) {
                    logLine("closing " + conn->name() + ": " + ex.what());
                }
                conn->forceClose();
            }
        });

    server.start();
    std::cout << "broker_server listening on 0.0.0.0:" << port
              << " with io_threads=" << threads
              << " data_dir=" << data_dir
              << " default_partitions=" << partitions
              << " append_batch_max_records=" << append_batch_max_records
              << " append_batch_linger_us=" << append_batch_linger_us
              << std::endl;
    loop.loop();
}
