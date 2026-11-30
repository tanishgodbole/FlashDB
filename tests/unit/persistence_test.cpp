#include "flashdb/commands/command_dispatcher.hpp"
#include "flashdb/persistence/persistence_manager.hpp"
#include "flashdb/storage/database.hpp"

#include <cstdlib>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unistd.h>

namespace {
void require(bool value, const char* message) {
    if (!value) { std::cerr << "FAIL: " << message << '\n'; std::exit(1); }
}

struct TemporaryDirectory {
    std::filesystem::path path = std::filesystem::temp_directory_path() /
        ("flashdb-persistence-" + std::to_string(::getpid()) + "-" +
         std::to_string(reinterpret_cast<std::uintptr_t>(this)));
    TemporaryDirectory() { std::filesystem::create_directories(path); }
    ~TemporaryDirectory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};

void test_aof_snapshot_and_recovery() {
    TemporaryDirectory directory;
    const auto aof = directory.path / "appendonly.aof";
    {
        flashdb::storage::Database database;
        flashdb::persistence::PersistenceManager persistence(
            directory.path, flashdb::persistence::FsyncPolicy::Always);
        flashdb::commands::CommandDispatcher recovery_dispatcher(database);
        persistence.recover(database, recovery_dispatcher);
        flashdb::commands::CommandDispatcher dispatcher(database, &persistence);
        require(dispatcher.execute({"SET", "string", "value"}) == "+OK\r\n", "SET is journaled");
        require(dispatcher.execute({"SET", "not-integer", "text"}) == "+OK\r\n", "invalid integer fixture");
        require(dispatcher.execute({"INCR", "not-integer"}).front() == '-', "invalid INCR is rejected");
        require(dispatcher.execute({"HSET", "string", "field", "value"}).front() == '-',
                "wrong-type HSET is rejected");
        require(dispatcher.execute({"INCR", "counter"}) == ":1\r\n", "INCR first result");
        require(dispatcher.execute({"INCR", "counter"}) == ":2\r\n", "INCR second result");
        require(dispatcher.execute({"HSET", "hash", "field", "hash-value"}) == ":1\r\n", "HSET is journaled");
        require(dispatcher.execute({"ZADD", "zset", "2.5", "member"}) == ":1\r\n", "ZADD is journaled");
        require(dispatcher.execute({"SET", "deleted", "temporary"}) == "+OK\r\n", "SET before DEL");
        require(dispatcher.execute({"DEL", "deleted"}) == ":1\r\n", "DEL is journaled");
        require(dispatcher.execute({"HSET", "invalid", "unpaired"}).front() == '-',
                "rejected writes are not reported as success");
        persistence.write_snapshot(database);
        require(dispatcher.execute({"INCR", "counter"}) == ":3\r\n", "post-snapshot write is journaled");
        const auto first_batch = persistence.replication_batch(0, 3);
        require(first_batch.current_sequence == 9, "replication batch exposes current AOF sequence");
        require(first_batch.commands.size() == 3 && first_batch.commands.front() ==
                flashdb::protocol::Command({"SET", "string", "value"}),
                "replication batch returns ordered AOF commands");
        const auto second_batch = persistence.replication_batch(3, 3);
        require(second_batch.commands.size() == 3 && second_batch.commands.front() ==
                flashdb::protocol::Command({"INCR", "counter"}),
                "replication batches resume after an exact sequence");
        const auto hash_batch = persistence.replication_batch(4, 1);
        require(hash_batch.commands.size() == 1 && hash_batch.commands.front() ==
                flashdb::protocol::Command({"HSET", "hash", "field", "hash-value"}),
                "replication batch preserves the HSET command and arguments");
        require(persistence.replication_batch(9).commands.empty(), "caught-up replica receives empty batch");
        const auto sync_reply = dispatcher.execute({"SYNC", "0"});
        require(sync_reply.starts_with("*2\r\n:9\r\n$"), "SYNC serializes replication watermark and command stream");
        require(std::filesystem::exists(directory.path / "snapshot.rdb"), "snapshot file is atomically published");
    }
    {
        flashdb::storage::Database recovered;
        flashdb::commands::CommandDispatcher replay(recovered);
        flashdb::persistence::PersistenceManager persistence(
            directory.path, flashdb::persistence::FsyncPolicy::Always);
        persistence.recover(recovered, replay);
        require(recovered.get("string") == "value", "string survives restart");
        require(recovered.get("not-integer") == "text", "rejected INCR does not corrupt the AOF");
        require(recovered.get("counter") == "3", "AOF after snapshot is replayed exactly once");
        require(!recovered.exists("deleted"), "DEL survives restart");
        require(recovered.hash_get("hash", "field") == "hash-value", "hash survives restart");
        require(recovered.sorted_set_score("zset", "member") == 2.5, "sorted set survives restart");
    }
    const auto append_torn_tail_and_recover = [&](const char* bytes, const char* description) {
        {
            std::ofstream tail(aof, std::ios::binary | std::ios::app);
            tail << bytes;
        }
        const auto size_with_torn_tail = std::filesystem::file_size(aof);
        {
            flashdb::storage::Database recovered;
            flashdb::commands::CommandDispatcher replay(recovered);
            flashdb::persistence::PersistenceManager persistence(
                directory.path, flashdb::persistence::FsyncPolicy::Always);
            persistence.recover(recovered, replay);
            require(recovered.get("counter") == "3", description);
        }
        require(std::filesystem::file_size(aof) < size_with_torn_tail,
                "recovery truncates incomplete trailing AOF bytes");
    };
    append_torn_tail_and_recover("999", "recovery tolerates an incomplete trailing AOF header");
    append_torn_tail_and_recover("999 100 12\npartial", "recovery tolerates an incomplete trailing AOF payload");
}

void test_replica_offset_and_read_only_mode() {
    TemporaryDirectory directory;
    {
        flashdb::storage::Database database;
        flashdb::persistence::PersistenceManager persistence(
            directory.path, flashdb::persistence::FsyncPolicy::Always);
        flashdb::commands::CommandDispatcher recovery(database);
        persistence.recover(database, recovery);
        flashdb::commands::CommandDispatcher replica(database, &persistence, true);
        require(replica.execute({"SET", "user-write", "blocked"}).starts_with("-ERR READONLY"),
                "replica rejects client writes");
        require(replica.execute_replication(1, {"SET", "seed", "value"}) == "+OK\r\n",
                "replica applies initial synchronized write");
        require(replica.execute_replication(2, {"INCR", "counter"}) == ":1\r\n",
                "replica applies ordered increment");
        require(replica.execute_replication(3, {"HSET", "hash", "field", "hash-value"}) == ":1\r\n",
                "replica applies HSET received from the primary");
        require(database.hash_get("hash", "field") == "hash-value",
                "replicated HSET is visible in the replica database");
        require(replica.replication_offset() == 3, "replica advances source offset after applying command");
        persistence.write_snapshot(database);
        require(replica.execute_replication(4, {"INCR", "counter"}) == ":2\r\n",
                "post-snapshot replicated write is journaled");
    }
    {
        flashdb::storage::Database recovered;
        flashdb::commands::CommandDispatcher replay(recovered);
        flashdb::persistence::PersistenceManager persistence(
            directory.path, flashdb::persistence::FsyncPolicy::Always);
        persistence.recover(recovered, replay);
        require(recovered.replication_offset() == 4, "replica source offset survives snapshot and AOF recovery");
        require(recovered.get("seed") == "value", "replicated key survives local recovery");
        require(recovered.get("counter") == "2", "replicated INCR is not replayed twice after restart");
        require(recovered.hash_get("hash", "field") == "hash-value",
                "replicated hash survives snapshot and AOF recovery");
    }
}

void test_corruption_detection() {
    TemporaryDirectory directory;
    {
        flashdb::storage::Database database;
        flashdb::persistence::PersistenceManager persistence(
            directory.path, flashdb::persistence::FsyncPolicy::Always);
        flashdb::commands::CommandDispatcher replay(database);
        persistence.recover(database, replay);
        flashdb::commands::CommandDispatcher dispatcher(database, &persistence);
        require(dispatcher.execute({"SET", "key", "value"}) == "+OK\r\n", "fixture writes AOF");
    }
    {
        std::fstream aof(directory.path / "appendonly.aof", std::ios::binary | std::ios::in | std::ios::out);
        std::string content((std::istreambuf_iterator<char>(aof)), std::istreambuf_iterator<char>());
        const auto first_header_end = content.find('\n');
        const auto record_header_end = content.find('\n', first_header_end + 1);
        require(record_header_end != std::string::npos, "fixture contains a complete AOF frame");
        const auto payload_offset = record_header_end + 1;
        content[payload_offset + 2] ^= 1;
        aof.clear();
        aof.seekp(0);
        aof.write(content.data(), static_cast<std::streamsize>(content.size()));
    }
    bool rejected = false;
    try {
        flashdb::storage::Database recovered;
        flashdb::commands::CommandDispatcher replay(recovered);
        flashdb::persistence::PersistenceManager persistence(
            directory.path, flashdb::persistence::FsyncPolicy::Always);
        persistence.recover(recovered, replay);
    } catch (const std::runtime_error& error) {
        rejected = std::string(error.what()).find("checksum") != std::string::npos;
    }
    require(rejected, "complete AOF checksum corruption is rejected");
}

void test_snapshot_corruption_detection() {
    TemporaryDirectory directory;
    {
        flashdb::storage::Database database;
        flashdb::persistence::PersistenceManager persistence(
            directory.path, flashdb::persistence::FsyncPolicy::Always);
        flashdb::commands::CommandDispatcher replay(database);
        persistence.recover(database, replay);
        flashdb::commands::CommandDispatcher dispatcher(database, &persistence);
        require(dispatcher.execute({"SET", "key", "snapshot-value"}) == "+OK\r\n", "snapshot fixture set");
        persistence.write_snapshot(database);
    }
    const auto path = directory.path / "snapshot.rdb";
    {
        const auto original = directory.path / "snapshot.good";
        std::filesystem::copy_file(path, original);
        std::filesystem::resize_file(path, std::filesystem::file_size(path) - 1);
        bool rejected_truncation = false;
        try {
            flashdb::storage::Database recovered;
            flashdb::commands::CommandDispatcher replay(recovered);
            flashdb::persistence::PersistenceManager persistence(
                directory.path, flashdb::persistence::FsyncPolicy::Always);
            persistence.recover(recovered, replay);
        } catch (const std::runtime_error& error) {
            rejected_truncation = std::string(error.what()).find("truncated snapshot") != std::string::npos;
        }
        require(rejected_truncation, "truncated snapshot payload is rejected");
        std::filesystem::copy_file(original, path, std::filesystem::copy_options::overwrite_existing);
    }
    {
        std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
        std::string content((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
        const auto header_end = content.find('\n');
        const auto frame_end = content.find('\n', header_end + 1);
        require(frame_end != std::string::npos, "snapshot fixture has a complete frame");
        content[frame_end + 1] ^= 1;
        file.clear();
        file.seekp(0);
        file.write(content.data(), static_cast<std::streamsize>(content.size()));
    }
    bool rejected = false;
    try {
        flashdb::storage::Database recovered;
        flashdb::commands::CommandDispatcher replay(recovered);
        flashdb::persistence::PersistenceManager persistence(
            directory.path, flashdb::persistence::FsyncPolicy::Always);
        persistence.recover(recovered, replay);
    } catch (const std::runtime_error& error) {
        rejected = std::string(error.what()).find("snapshot checksum") != std::string::npos;
    }
    require(rejected, "snapshot checksum corruption is rejected");
}

void test_exclusive_data_directory_lock() {
    TemporaryDirectory directory;
    flashdb::storage::Database first_database;
    flashdb::commands::CommandDispatcher first_replay(first_database);
    flashdb::persistence::PersistenceManager first(
        directory.path, flashdb::persistence::FsyncPolicy::Always);
    first.recover(first_database, first_replay);

    flashdb::storage::Database second_database;
    flashdb::commands::CommandDispatcher second_replay(second_database);
    flashdb::persistence::PersistenceManager second(
        directory.path, flashdb::persistence::FsyncPolicy::Always);
    bool rejected = false;
    try { second.recover(second_database, second_replay); }
    catch (const std::runtime_error& error) {
        rejected = std::string(error.what()).find("already in use") != std::string::npos;
    }
    require(rejected, "only one process can own a persistence directory");
}
}

int main() {
    test_aof_snapshot_and_recovery();
    test_replica_offset_and_read_only_mode();
    test_corruption_detection();
    test_snapshot_corruption_detection();
    test_exclusive_data_directory_lock();
    std::cout << "Persistence tests passed\n";
}
