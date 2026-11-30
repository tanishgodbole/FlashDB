#include "flashdb/networking/tcp_server.hpp"

#include <charconv>
#include <cstdint>
#include <iostream>
#include <filesystem>
#include <chrono>
#include <string_view>
#include <limits>
#include <string>
#include <utility>

namespace {
void usage() {
    std::cerr << "usage: flashdb-server [port] [--data-dir PATH] [--fsync always|everysec|no] "
                 "[--snapshot-interval SECONDS] [--max-memory BYTES] [--replicaof HOST:PORT]\n";
}
}

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
        usage();
        return 0;
    }
    std::uint16_t port = 6379;
    std::filesystem::path data_directory = "./data";
    std::size_t max_memory_bytes = 0;
    std::string replica_host;
    std::uint16_t replica_port = 0;
    auto fsync_policy = flashdb::persistence::FsyncPolicy::EverySecond;
    unsigned int snapshot_seconds = 0;
    int argument = 1;
    if (argument < argc && argv[argument][0] != '-') {
        unsigned int parsed = 0;
        const std::string_view arg(argv[argument]);
        const auto result = std::from_chars(arg.data(), arg.data() + arg.size(), parsed);
        if (result.ec != std::errc{} || result.ptr != arg.data() + arg.size() || parsed == 0 || parsed > 65535) {
            std::cerr << "invalid port\n"; usage(); return 2;
        }
        port = static_cast<std::uint16_t>(parsed);
        ++argument;
    }
    while (argument < argc) {
        const std::string_view option(argv[argument++]);
        if (argument >= argc) { usage(); return 2; }
        const std::string_view value(argv[argument++]);
        if (option == "--data-dir") {
            if (value.empty()) { usage(); return 2; }
            data_directory = value;
        } else if (option == "--fsync") {
            if (value == "always") fsync_policy = flashdb::persistence::FsyncPolicy::Always;
            else if (value == "everysec") fsync_policy = flashdb::persistence::FsyncPolicy::EverySecond;
            else if (value == "no") fsync_policy = flashdb::persistence::FsyncPolicy::Never;
            else { std::cerr << "invalid fsync policy\n"; usage(); return 2; }
        } else if (option == "--snapshot-interval") {
            unsigned int parsed = 0;
            const auto result = std::from_chars(value.data(), value.data() + value.size(), parsed);
            if (result.ec != std::errc{} || result.ptr != value.data() + value.size() || parsed > 86400) {
                std::cerr << "invalid snapshot interval\n"; usage(); return 2;
            }
            snapshot_seconds = parsed;
        } else if (option == "--max-memory") {
            unsigned long long parsed = 0;
            const auto result = std::from_chars(value.data(), value.data() + value.size(), parsed);
            if (result.ec != std::errc{} || result.ptr != value.data() + value.size() ||
                parsed > std::numeric_limits<std::size_t>::max()) {
                std::cerr << "invalid max-memory value\n"; usage(); return 2;
            }
            max_memory_bytes = static_cast<std::size_t>(parsed);
        } else if (option == "--replicaof") {
            const auto separator = value.rfind(':');
            if (separator == std::string_view::npos || separator == 0 || separator + 1 >= value.size()) {
                std::cerr << "invalid replicaof endpoint\n"; usage(); return 2;
            }
            unsigned int parsed = 0;
            const auto port_text = value.substr(separator + 1);
            const auto result = std::from_chars(port_text.data(), port_text.data() + port_text.size(), parsed);
            if (result.ec != std::errc{} || result.ptr != port_text.data() + port_text.size() ||
                parsed == 0 || parsed > 65535) {
                std::cerr << "invalid replicaof port\n"; usage(); return 2;
            }
            replica_host = value.substr(0, separator);
            replica_port = static_cast<std::uint16_t>(parsed);
        } else {
            std::cerr << "unknown option: " << option << '\n'; usage(); return 2;
        }
    }
    try {
        flashdb::networking::TcpServer(port, 0, data_directory, fsync_policy,
            std::chrono::seconds(snapshot_seconds), max_memory_bytes,
            std::move(replica_host), replica_port).run();
    }
    catch (const std::exception& error) { std::cerr << "flashdb-server: " << error.what() << '\n'; return 1; }
    return 0;
}
