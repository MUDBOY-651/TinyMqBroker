#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdlib>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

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

std::pair<std::string, uint16_t> parseEndpoint(const std::string& endpoint) {
    const size_t pos = endpoint.rfind(':');
    if (pos == std::string::npos) {
        throw std::runtime_error("server must be host:port");
    }
    std::string host = endpoint.substr(0, pos);
    int port = std::stoi(endpoint.substr(pos + 1));
    return {host, static_cast<uint16_t>(port)};
}

int connectTo(const std::string& host, uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        throw std::runtime_error("socket failed");
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) <= 0) {
        ::close(fd);
        throw std::runtime_error("invalid server ip");
    }
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) < 0) {
        ::close(fd);
        throw std::runtime_error(std::string("connect failed: ") +
                                 std::strerror(errno));
    }
    return fd;
}

bool writeFully(int fd, const std::string& data) {
    size_t written = 0;
    while (written < data.size()) {
        ssize_t n = ::write(fd, data.data() + written, data.size() - written);
        if (n <= 0) {
            return false;
        }
        written += static_cast<size_t>(n);
    }
    return true;
}

bool readFully(int fd, std::string* out, size_t len) {
    out->assign(len, '\0');
    size_t read_bytes = 0;
    while (read_bytes < len) {
        ssize_t n = ::read(fd, out->data() + read_bytes, len - read_bytes);
        if (n <= 0) {
            return false;
        }
        read_bytes += static_cast<size_t>(n);
    }
    return true;
}

}  // namespace

int main(int argc, char* argv[]) {
    try {
        const auto [host, port] =
            parseEndpoint(getStringArg(argc, argv, "--server", "127.0.0.1:8080"));
        const int connections = getIntArg(argc, argv, "--connections", 1);
        const int requests = getIntArg(argc, argv, "--requests", 1);
        const int message_size = getIntArg(argc, argv, "--message-size", 256);
        const std::string message(static_cast<size_t>(message_size), 'x');

        std::vector<int> fds;
        fds.reserve(static_cast<size_t>(connections));
        for (int i = 0; i < connections; ++i) {
            fds.push_back(connectTo(host, port));
        }

        int ok = 0;
        for (int fd : fds) {
            for (int i = 0; i < requests; ++i) {
                std::string response;
                if (writeFully(fd, message) &&
                    readFully(fd, &response, message.size()) &&
                    response == message) {
                    ++ok;
                }
            }
        }

        for (int fd : fds) {
            ::close(fd);
        }

        const int total = connections * requests;
        std::cout << "echo_client ok=" << ok << "/" << total << std::endl;
        return ok == total ? 0 : 1;
    } catch (const std::exception& ex) {
        std::cerr << ex.what() << std::endl;
        return 1;
    }
}
