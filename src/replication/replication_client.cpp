#include "flashdb/replication/replication_client.hpp"

#include "flashdb/commands/command_dispatcher.hpp"
#include "flashdb/protocol/resp.hpp"

#include <array>
#include <algorithm>
#include <charconv>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <thread>

#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

namespace flashdb::replication {
namespace {

class Socket {
public:
    explicit Socket(int descriptor = -1) : descriptor_(descriptor) {}
    ~Socket() { if (descriptor_ >= 0) ::close(descriptor_); }
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    Socket(Socket&& other) noexcept : descriptor_(other.descriptor_) { other.descriptor_ = -1; }
    [[nodiscard]] int get() const noexcept { return descriptor_; }
private:
    int descriptor_;
};

void read_exact(int fd, char* output, std::size_t size, std::stop_token stop) {
    std::size_t offset = 0;
    while (offset < size) {
        if (stop.stop_requested()) throw std::runtime_error("replication stopped");
        const auto count = ::recv(fd, output + offset, size - offset, 0);
        if (count > 0) offset += static_cast<std::size_t>(count);
        else if (count == 0) throw std::runtime_error("primary closed replication connection");
        else if (errno == EINTR) continue;
        else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            throw std::runtime_error("primary replication response timed out");
        }
        else throw std::runtime_error("replication read failed: " + std::string(std::strerror(errno)));
    }
}

std::string read_line(int fd, std::stop_token stop) {
    std::string result;
    while (result.size() < 128) {
        char byte = 0;
        read_exact(fd, &byte, 1, stop);
        result.push_back(byte);
        if (result.size() >= 2 && result.ends_with("\r\n")) {
            result.resize(result.size() - 2);
            return result;
        }
    }
    throw std::runtime_error("replication response line is too long");
}

std::uint64_t parse_u64(std::string_view value) {
    std::uint64_t result = 0;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    if (value.empty() || parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size()) {
        throw std::runtime_error("invalid replication sequence in primary response");
    }
    return result;
}

struct SyncReply {
    std::uint64_t current_sequence{0};
    std::string encoded_commands;
};

SyncReply read_sync_reply(int fd, std::stop_token stop) {
    char prefix = 0;
    read_exact(fd, &prefix, 1, stop);
    if (prefix == '-') throw std::runtime_error("primary rejected replication request: " + read_line(fd, stop));
    if (prefix != '*') throw std::runtime_error("invalid replication response array");
    if (read_line(fd, stop) != "2") throw std::runtime_error("invalid replication response shape");

    read_exact(fd, &prefix, 1, stop);
    if (prefix != ':') throw std::runtime_error("invalid replication sequence response");
    const auto current = parse_u64(read_line(fd, stop));

    read_exact(fd, &prefix, 1, stop);
    if (prefix != '$') throw std::runtime_error("invalid replication command payload");
    const auto length = parse_u64(read_line(fd, stop));
    if (length > 514ULL * 1024ULL * 1024ULL) {
        throw std::runtime_error("replication response exceeds maximum single-record limit");
    }
    std::string payload(static_cast<std::size_t>(length), '\0');
    if (!payload.empty()) read_exact(fd, payload.data(), payload.size(), stop);
    std::array<char, 2> terminator{};
    read_exact(fd, terminator.data(), terminator.size(), stop);
    if (terminator != std::array<char, 2>{'\r', '\n'}) {
        throw std::runtime_error("replication payload missing RESP terminator");
    }
    return {current, std::move(payload)};
}

Socket connect_primary(const std::string& host, std::uint16_t port, std::stop_token stop) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* addresses = nullptr;
    const std::string service = std::to_string(port);
    const int lookup = ::getaddrinfo(host.c_str(), service.c_str(), &hints, &addresses);
    if (lookup != 0) throw std::runtime_error("cannot resolve primary host: " + std::string(gai_strerror(lookup)));
    struct AddressGuard {
        addrinfo* addresses;
        ~AddressGuard() { if (addresses != nullptr) ::freeaddrinfo(addresses); }
    } guard{addresses};

    for (addrinfo* address = addresses; address != nullptr && !stop.stop_requested(); address = address->ai_next) {
        Socket socket(::socket(address->ai_family, address->ai_socktype | SOCK_CLOEXEC, address->ai_protocol));
        if (socket.get() < 0) continue;
        const int flags = ::fcntl(socket.get(), F_GETFL, 0);
        if (flags < 0 || ::fcntl(socket.get(), F_SETFL, flags | O_NONBLOCK) < 0) continue;
        const int result = ::connect(socket.get(), address->ai_addr, address->ai_addrlen);
        if (result == 0) {
            (void)::fcntl(socket.get(), F_SETFL, flags);
            timeval timeout{5, 0};
            (void)::setsockopt(socket.get(), SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
            (void)::setsockopt(socket.get(), SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
            return socket;
        }
        if (errno != EINPROGRESS) continue;
        pollfd event{socket.get(), POLLOUT, 0};
        const int ready = ::poll(&event, 1, 500);
        if (ready <= 0 || stop.stop_requested()) continue;
        int error = 0;
        socklen_t error_size = sizeof(error);
        if (::getsockopt(socket.get(), SOL_SOCKET, SO_ERROR, &error, &error_size) < 0 || error != 0) continue;
        (void)::fcntl(socket.get(), F_SETFL, flags);
        timeval timeout{5, 0};
        (void)::setsockopt(socket.get(), SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
        (void)::setsockopt(socket.get(), SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
        return socket;
    }
    throw std::runtime_error("cannot connect to primary");
}

void write_all(int fd, std::string_view bytes, std::stop_token stop) {
    std::size_t offset = 0;
    while (offset < bytes.size()) {
        if (stop.stop_requested()) throw std::runtime_error("replication stopped");
        const auto count = ::send(fd, bytes.data() + offset, bytes.size() - offset, MSG_NOSIGNAL);
        if (count > 0) offset += static_cast<std::size_t>(count);
        else if (count < 0 && errno == EINTR) continue;
        else if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            throw std::runtime_error("primary replication write timed out");
        }
        else throw std::runtime_error("replication write failed: " + std::string(std::strerror(errno)));
    }
}

void apply_payload(commands::CommandDispatcher& dispatcher, std::string_view payload,
                   std::uint64_t start_offset) {
    std::size_t consumed_total = 0;
    auto offset = start_offset;
    while (consumed_total < payload.size()) {
        const auto parsed = protocol::parse_command(payload.substr(consumed_total));
        if (parsed.status != protocol::ParseStatus::Complete || parsed.consumed == 0) {
            throw std::runtime_error("primary sent an invalid replication command");
        }
        if (offset == std::numeric_limits<std::uint64_t>::max()) {
            throw std::runtime_error("replication sequence exhausted");
        }
        ++offset;
        const auto response = dispatcher.execute_replication(offset, parsed.command);
        if (!response.empty() && response.front() == '-') {
            throw std::runtime_error("replica rejected primary command: " + response);
        }
        consumed_total += parsed.consumed;
    }
}

bool wait_or_stop(std::stop_token stop, std::chrono::milliseconds duration) {
    const auto end = std::chrono::steady_clock::now() + duration;
    while (!stop.stop_requested() && std::chrono::steady_clock::now() < end) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    return stop.stop_requested();
}

}  // namespace

ReplicationClient::ReplicationClient(std::string host, std::uint16_t port,
                                     commands::CommandDispatcher& dispatcher)
    : host_(std::move(host)), port_(port), dispatcher_(dispatcher) {}

ReplicationClient::~ReplicationClient() { stop(); }

void ReplicationClient::start() {
    if (worker_.joinable()) throw std::logic_error("replication client already started");
    worker_ = std::jthread([this](std::stop_token stop) { run(stop); });
}

void ReplicationClient::stop() {
    if (!worker_.joinable()) return;
    worker_.request_stop();
    worker_.join();
}

void ReplicationClient::run(std::stop_token stop) {
    std::chrono::milliseconds backoff{100};
    while (!stop.stop_requested()) {
        try {
            auto socket = connect_primary(host_, port_, stop);
            backoff = std::chrono::milliseconds(100);
            while (!stop.stop_requested()) {
                const auto offset = dispatcher_.replication_offset();
                const auto request = protocol::encode_array_header(2) +
                    protocol::encode_bulk_string("SYNC") +
                    protocol::encode_bulk_string(std::to_string(offset));
                write_all(socket.get(), request, stop);
                const auto reply = read_sync_reply(socket.get(), stop);
                if (reply.encoded_commands.empty() && reply.current_sequence > offset) {
                    throw std::runtime_error("primary replication log has a sequence gap");
                }
                apply_payload(dispatcher_, reply.encoded_commands, offset);
                if (dispatcher_.replication_offset() > reply.current_sequence) {
                    throw std::runtime_error("replica offset exceeds primary sequence");
                }
                if (reply.encoded_commands.empty()) (void)wait_or_stop(stop, std::chrono::milliseconds(100));
            }
        } catch (const std::exception& error) {
            if (stop.stop_requested()) return;
            std::cerr << "flashdb replication: " << error.what() << "; retrying in "
                      << backoff.count() << " ms\n";
            if (wait_or_stop(stop, backoff)) return;
            backoff = std::min(backoff * 2, std::chrono::milliseconds(5000));
        }
    }
}

}  // namespace flashdb::replication
