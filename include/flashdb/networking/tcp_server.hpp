#pragma once

#include <cstdint>
#include <cstddef>
#include <chrono>
#include <filesystem>
#include <string>
#include "flashdb/persistence/persistence_manager.hpp"

namespace flashdb::networking {

class TcpServer {
public:
    explicit TcpServer(std::uint16_t port, std::size_t worker_count = 0,
                       std::filesystem::path data_directory = "./data",
                       persistence::FsyncPolicy fsync_policy = persistence::FsyncPolicy::EverySecond,
                       std::chrono::seconds snapshot_interval = std::chrono::seconds::zero(),
                       std::size_t max_memory_bytes = 0,
                       std::string replica_host = {}, std::uint16_t replica_port = 0);
    void run();

private:
    std::uint16_t port_;
    std::size_t worker_count_;
    std::filesystem::path data_directory_;
    persistence::FsyncPolicy fsync_policy_;
    std::chrono::seconds snapshot_interval_;
    std::size_t max_memory_bytes_;
    std::string replica_host_;
    std::uint16_t replica_port_;
};

}  // namespace flashdb::networking
