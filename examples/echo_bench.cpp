#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

enum class ConnState { kConnecting, kRunning, kDone, kFailed };

struct Connection {
    int fd = -1;
    ConnState state = ConnState::kConnecting;
    size_t write_offset = 0;
    size_t read_offset = 0;
    int completed = 0;
    Clock::time_point request_start;
    std::string response;
};

struct Options {
    std::string server = "127.0.0.1:8080";
    int connections = 1;
    int requests_per_connection = 1;
    int message_size = 256;
    int timeout_ms = 30000;
    int connect_batch_size = 100;
    int connect_batch_delay_ms = 10;
};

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

void printUsage(const char* program) {
    std::cout << "Usage: " << program
              << " [--server 127.0.0.1:8080]"
              << " [--connections 1000]"
              << " [--requests 100]"
              << " [--message-size 256]"
              << " [--timeout-ms 30000]"
              << " [--connect-batch-size 100]"
              << " [--connect-batch-delay-ms 10]\n";
}

Options parseOptions(int argc, char* argv[]) {
    Options options;
    options.server = getStringArg(argc, argv, "--server", options.server);
    options.connections = getIntArg(argc, argv, "--connections", options.connections);
    options.requests_per_connection =
        getIntArg(argc, argv, "--requests", options.requests_per_connection);
    options.message_size = getIntArg(argc, argv, "--message-size", options.message_size);
    options.timeout_ms = getIntArg(argc, argv, "--timeout-ms", options.timeout_ms);
    options.connect_batch_size =
        getIntArg(argc, argv, "--connect-batch-size", options.connect_batch_size);
    options.connect_batch_delay_ms = getIntArg(
        argc, argv, "--connect-batch-delay-ms", options.connect_batch_delay_ms);

    if (options.connections <= 0) {
        throw std::runtime_error("--connections must be > 0");
    }
    if (options.requests_per_connection <= 0) {
        throw std::runtime_error("--requests must be > 0");
    }
    if (options.message_size <= 0) {
        throw std::runtime_error("--message-size must be > 0");
    }
    if (options.timeout_ms <= 0) {
        throw std::runtime_error("--timeout-ms must be > 0");
    }
    if (options.connect_batch_size <= 0) {
        throw std::runtime_error("--connect-batch-size must be > 0");
    }
    if (options.connect_batch_delay_ms < 0) {
        throw std::runtime_error("--connect-batch-delay-ms must be >= 0");
    }
    return options;
}

std::pair<std::string, uint16_t> parseEndpoint(const std::string& endpoint) {
    const size_t pos = endpoint.rfind(':');
    if (pos == std::string::npos) {
        throw std::runtime_error("server must be host:port");
    }
    std::string host = endpoint.substr(0, pos);
    int port = std::stoi(endpoint.substr(pos + 1));
    if (port <= 0 || port > 65535) {
        throw std::runtime_error("server port out of range");
    }
    return {host, static_cast<uint16_t>(port)};
}

void setNonBlocking(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        throw std::runtime_error(std::string("fcntl(O_NONBLOCK) failed: ") +
                                 std::strerror(errno));
    }
}

void setTcpNoDelay(int fd) {
    int on = 1;
    if (::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof on) < 0) {
        throw std::runtime_error(std::string("setsockopt(TCP_NODELAY) failed: ") +
                                 std::strerror(errno));
    }
}

sockaddr_in makeSockAddr(const std::string& host, uint16_t port) {
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) <= 0) {
        throw std::runtime_error("invalid server ip");
    }
    return addr;
}

Connection startConnection(const sockaddr_in& addr, size_t message_size) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        throw std::runtime_error(std::string("socket failed: ") + std::strerror(errno));
    }

    try {
        setNonBlocking(fd);
        setTcpNoDelay(fd);
    } catch (...) {
        ::close(fd);
        throw;
    }

    int rc = ::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof addr);
    if (rc < 0 && errno != EINPROGRESS) {
        std::string error = std::strerror(errno);
        ::close(fd);
        throw std::runtime_error("connect failed: " + error);
    }

    Connection conn;
    conn.fd = fd;
    conn.state = rc == 0 ? ConnState::kRunning : ConnState::kConnecting;
    conn.response.assign(message_size, '\0');
    return conn;
}

bool finishConnecting(Connection* conn) {
    int err = 0;
    socklen_t len = sizeof err;
    if (::getsockopt(conn->fd, SOL_SOCKET, SO_ERROR, &err, &len) < 0) {
        err = errno;
    }
    if (err != 0) {
        conn->state = ConnState::kFailed;
        return false;
    }

    conn->state = ConnState::kRunning;
    return true;
}

void closeConnection(Connection* conn, ConnState state) {
    if (conn->fd >= 0) {
        ::close(conn->fd);
        conn->fd = -1;
    }
    conn->state = state;
}

short wantedEvents(const Connection& conn, size_t message_size) {
    if (conn.state == ConnState::kConnecting) {
        return POLLOUT;
    }
    if (conn.state != ConnState::kRunning) {
        return 0;
    }
    if (conn.write_offset < message_size) {
        return POLLOUT;
    }
    return POLLIN;
}

bool sendRequest(Connection* conn, const std::string& message) {
    if (conn->write_offset == 0) {
        conn->request_start = Clock::now();
    }

    while (conn->write_offset < message.size()) {
        const char* data = message.data() + conn->write_offset;
        const size_t len = message.size() - conn->write_offset;
        ssize_t n = ::write(conn->fd, data, len);
        if (n > 0) {
            conn->write_offset += static_cast<size_t>(n);
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return true;
        }
        return false;
    }
    return true;
}

bool readResponse(Connection* conn,
                  const std::string& message,
                  int requests_per_connection,
                  std::vector<int64_t>* latencies_us) {
    while (conn->read_offset < message.size()) {
        char* data = &conn->response[0] + conn->read_offset;
        const size_t len = message.size() - conn->read_offset;
        ssize_t n = ::read(conn->fd, data, len);
        if (n > 0) {
            conn->read_offset += static_cast<size_t>(n);
            continue;
        }
        if (n == 0) {
            return false;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return true;
        }
        return false;
    }

    if (conn->response != message) {
        return false;
    }

    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        Clock::now() - conn->request_start);
    latencies_us->push_back(elapsed.count());
    ++conn->completed;

    if (conn->completed >= requests_per_connection) {
        closeConnection(conn, ConnState::kDone);
        return true;
    }

    conn->write_offset = 0;
    conn->read_offset = 0;
    return true;
}

size_t countConnecting(const std::vector<Connection>& conns) {
    size_t connecting = 0;
    for (const Connection& conn : conns) {
        if (conn.state == ConnState::kConnecting) {
            ++connecting;
        }
    }
    return connecting;
}

void waitForConnectingBatch(std::vector<Connection>* conns, int timeout_ms) {
    while (countConnecting(*conns) > 0) {
        std::vector<pollfd> pollfds;
        std::vector<size_t> indices;
        pollfds.reserve(countConnecting(*conns));
        indices.reserve(pollfds.capacity());

        for (size_t i = 0; i < conns->size(); ++i) {
            if ((*conns)[i].state != ConnState::kConnecting) {
                continue;
            }
            pollfd pfd{};
            pfd.fd = (*conns)[i].fd;
            pfd.events = POLLOUT;
            pfd.revents = 0;
            pollfds.push_back(pfd);
            indices.push_back(i);
        }

        int n = ::poll(pollfds.data(), pollfds.size(), timeout_ms);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw std::runtime_error(std::string("poll during connect failed: ") +
                                     std::strerror(errno));
        }
        if (n == 0) {
            throw std::runtime_error("connect warmup timeout");
        }

        for (size_t i = 0; i < pollfds.size(); ++i) {
            if (pollfds[i].revents == 0) {
                continue;
            }
            Connection& conn = (*conns)[indices[i]];
            if (!finishConnecting(&conn)) {
                closeConnection(&conn, ConnState::kFailed);
                throw std::runtime_error("connect warmup failed");
            }
        }
    }
}

std::vector<Connection> establishConnections(const sockaddr_in& addr,
                                             const Options& options,
                                             size_t message_size) {
    std::vector<Connection> conns;
    conns.reserve(static_cast<size_t>(options.connections));

    while (conns.size() < static_cast<size_t>(options.connections)) {
        const size_t remaining =
            static_cast<size_t>(options.connections) - conns.size();
        const size_t batch_size = std::min(
            remaining, static_cast<size_t>(options.connect_batch_size));

        for (size_t i = 0; i < batch_size; ++i) {
            conns.push_back(startConnection(addr, message_size));
        }

        waitForConnectingBatch(&conns, options.timeout_ms);

        if (conns.size() < static_cast<size_t>(options.connections) &&
            options.connect_batch_delay_ms > 0) {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(options.connect_batch_delay_ms));
        }
    }

    return conns;
}

void resetForMeasuredRun(std::vector<Connection>* conns, size_t message_size) {
    for (Connection& conn : *conns) {
        conn.state = ConnState::kRunning;
        conn.write_offset = 0;
        conn.read_offset = 0;
        conn.completed = 0;
        conn.response.assign(message_size, '\0');
    }
}

int64_t percentile(const std::vector<int64_t>& sorted, int pct) {
    if (sorted.empty()) {
        return 0;
    }
    size_t rank = (static_cast<size_t>(pct) * sorted.size() + 99) / 100;
    if (rank == 0) {
        rank = 1;
    }
    return sorted[rank - 1];
}

}  // namespace

int main(int argc, char* argv[]) {
    if (getBoolArg(argc, argv, "--help")) {
        printUsage(argv[0]);
        return 0;
    }

    ::signal(SIGPIPE, SIG_IGN);

    try {
        const Options options = parseOptions(argc, argv);
        const auto [host, port] = parseEndpoint(options.server);
        const sockaddr_in addr = makeSockAddr(host, port);
        const std::string message(static_cast<size_t>(options.message_size), 'x');
        const size_t expected_requests =
            static_cast<size_t>(options.connections) *
            static_cast<size_t>(options.requests_per_connection);

        const auto connect_start = Clock::now();
        std::vector<Connection> conns =
            establishConnections(addr, options, message.size());
        const auto connect_elapsed =
            std::chrono::duration_cast<std::chrono::microseconds>(
                Clock::now() - connect_start);
        resetForMeasuredRun(&conns, message.size());

        std::vector<int64_t> latencies_us;
        latencies_us.reserve(expected_requests);

        size_t active_connections = conns.size();
        size_t failed_connections = 0;
        const auto bench_start = Clock::now();

        while (active_connections > 0) {
            std::vector<pollfd> pollfds;
            std::vector<size_t> indices;
            pollfds.reserve(active_connections);
            indices.reserve(active_connections);

            for (size_t i = 0; i < conns.size(); ++i) {
                short events = wantedEvents(conns[i], message.size());
                if (events == 0) {
                    continue;
                }
                pollfd pfd{};
                pfd.fd = conns[i].fd;
                pfd.events = events;
                pfd.revents = 0;
                pollfds.push_back(pfd);
                indices.push_back(i);
            }

            int n = ::poll(pollfds.data(), pollfds.size(), options.timeout_ms);
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                throw std::runtime_error(std::string("poll failed: ") +
                                         std::strerror(errno));
            }
            if (n == 0) {
                throw std::runtime_error("poll timeout; benchmark made no progress");
            }

            for (size_t i = 0; i < pollfds.size(); ++i) {
                if (pollfds[i].revents == 0) {
                    continue;
                }

                Connection& conn = conns[indices[i]];
                if ((pollfds[i].revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                    closeConnection(&conn, ConnState::kFailed);
                    --active_connections;
                    ++failed_connections;
                    continue;
                }

                if ((pollfds[i].revents & POLLOUT) != 0 &&
                    !sendRequest(&conn, message)) {
                    closeConnection(&conn, ConnState::kFailed);
                    --active_connections;
                    ++failed_connections;
                    continue;
                }

                if ((pollfds[i].revents & POLLIN) != 0 &&
                    !readResponse(&conn, message, options.requests_per_connection,
                                  &latencies_us)) {
                    closeConnection(&conn, ConnState::kFailed);
                    --active_connections;
                    ++failed_connections;
                    continue;
                }

                if (conn.state == ConnState::kDone) {
                    --active_connections;
                }
            }
        }

        const auto bench_elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
            Clock::now() - bench_start);

        std::sort(latencies_us.begin(), latencies_us.end());
        const double seconds = static_cast<double>(bench_elapsed.count()) / 1000000.0;
        const double throughput =
            seconds > 0.0 ? static_cast<double>(latencies_us.size()) / seconds : 0.0;

        std::cout << "echo_bench"
                  << " connections=" << options.connections
                  << " requests_per_connection=" << options.requests_per_connection
                  << " message_size=" << options.message_size
                  << " connect_batch_size=" << options.connect_batch_size
                  << " connect_batch_delay_ms=" << options.connect_batch_delay_ms
                  << "\nconnected=" << conns.size()
                  << " connect_warmup_ms=" << connect_elapsed.count() / 1000.0
                  << "\ncompleted=" << latencies_us.size() << "/" << expected_requests
                  << " failed_connections=" << failed_connections
                  << " duration_ms=" << bench_elapsed.count() / 1000.0
                  << " throughput_req_per_s=" << throughput
                  << "\np50_us=" << percentile(latencies_us, 50)
                  << " p95_us=" << percentile(latencies_us, 95)
                  << " p99_us=" << percentile(latencies_us, 99)
                  << " max_us=" << (latencies_us.empty() ? 0 : latencies_us.back())
                  << std::endl;

        return latencies_us.size() == expected_requests && failed_connections == 0 ? 0 : 1;
    } catch (const std::exception& ex) {
        std::cerr << ex.what() << std::endl;
        return 1;
    }
}
