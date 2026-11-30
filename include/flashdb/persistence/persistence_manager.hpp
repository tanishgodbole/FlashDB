#pragma once

#include "flashdb/protocol/resp.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include <utility>

namespace flashdb::storage { class Database; }
namespace flashdb::commands { class CommandDispatcher; }

namespace flashdb::persistence {

enum class FsyncPolicy { Always, EverySecond, Never };

class PersistenceManager {
public:
    struct ReplicationBatch {
        std::uint64_t current_sequence{0};
        std::vector<protocol::Command> commands;
    };
    PersistenceManager(std::filesystem::path directory, FsyncPolicy policy);
    ~PersistenceManager();

    PersistenceManager(const PersistenceManager&) = delete;
    PersistenceManager& operator=(const PersistenceManager&) = delete;

    void recover(storage::Database& database, commands::CommandDispatcher& dispatcher);
    [[nodiscard]] std::string execute_write(
        const protocol::Command& command, const std::function<bool()>& validate,
        const std::function<std::string()>& apply,
        const protocol::Command* journal_command = nullptr,
        const std::function<std::vector<std::string>()>& take_evicted = {},
        const std::function<void()>& after_commit = {});
    void write_snapshot(storage::Database& database);
    void start_periodic_snapshots(storage::Database& database,
                                  std::chrono::seconds interval);
    [[nodiscard]] ReplicationBatch replication_batch(std::uint64_t after_sequence,
                                                    std::size_t max_commands = 256,
                                                    std::size_t max_bytes = 4 * 1024 * 1024);

    [[nodiscard]] const std::filesystem::path& directory() const noexcept { return directory_; }

private:
    void append_locked(const protocol::Command& command);
    void sync_loop();
    void snapshot_loop(storage::Database& database, std::chrono::seconds interval);
    void sync_locked();

    std::filesystem::path directory_;
    std::filesystem::path aof_path_;
    std::filesystem::path snapshot_path_;
    FsyncPolicy policy_;
    int aof_fd_{-1};
    std::uint64_t sequence_{0};
    std::vector<std::pair<std::uint64_t, std::uint64_t>> aof_record_offsets_;
    bool failed_{false};
    bool dirty_{false};
    bool stopping_{false};
    std::string failure_message_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::thread sync_thread_;
    std::thread snapshot_thread_;
};

}  // namespace flashdb::persistence
