#include "flashdb/persistence/persistence_manager.hpp"

#include "flashdb/commands/command_dispatcher.hpp"
#include "flashdb/protocol/resp.hpp"
#include "flashdb/storage/database.hpp"

#include <algorithm>
#include <charconv>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <vector>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace flashdb::persistence {
namespace {

constexpr std::string_view kAofMagic = "FLASHDB-AOF 1";
constexpr std::string_view kSnapshotMagic = "FLASHDB-SNAPSHOT 1 ";
constexpr std::uint64_t kMaxRecordSize = 2ULL * 1024ULL * 1024ULL * 1024ULL;
constexpr std::uint64_t kMaxReplicationRecordSize = 513ULL * 1024ULL * 1024ULL;

std::uint32_t crc32(std::string_view bytes) {
    std::uint32_t crc = 0xffffffffU;
    for (const char character : bytes) {
        const auto byte = static_cast<unsigned char>(character);
        crc ^= byte;
        for (int bit = 0; bit < 8; ++bit) {
            const std::uint32_t mask = 0U - (crc & 1U);
            crc = (crc >> 1U) ^ (0xedb88320U & mask);
        }
    }
    return ~crc;
}

std::string encode_command(const protocol::Command& command) {
    std::string result = protocol::encode_array_header(command.size());
    for (const auto& argument : command) result += protocol::encode_bulk_string(argument);
    return result;
}

protocol::Command parse_encoded_command(std::string_view encoded) {
    auto parsed = protocol::parse_command(encoded);
    if (parsed.status != protocol::ParseStatus::Complete || parsed.consumed != encoded.size()) {
        throw std::runtime_error("corrupt persistence record: invalid RESP command");
    }
    return std::move(parsed.command);
}

std::string frame_header(std::uint64_t sequence, std::string_view payload) {
    std::ostringstream header;
    header << sequence << ' ' << payload.size() << ' ' << crc32(payload) << '\n';
    return header.str();
}

std::string snapshot_frame_header(std::string_view payload) {
    std::ostringstream header;
    header << payload.size() << ' ' << crc32(payload) << '\n';
    return header.str();
}

void write_all(int fd, std::string_view bytes) {
    std::size_t offset = 0;
    while (offset < bytes.size()) {
        const ssize_t count = ::write(fd, bytes.data() + offset, bytes.size() - offset);
        if (count > 0) offset += static_cast<std::size_t>(count);
        else if (count < 0 && errno == EINTR) continue;
        else if (count == 0) throw std::runtime_error("persistence write made no progress");
        else throw std::runtime_error("persistence write failed: " + std::string(std::strerror(errno)));
    }
}

bool read_line(std::istream& input, std::string& line) {
    line.clear();
    char byte = 0;
    while (input.get(byte)) {
        if (byte == '\n') return true;
        line.push_back(byte);
        if (line.size() > 256) throw std::runtime_error("corrupt persistence record: header too long");
    }
    return false;
}

bool parse_u64(std::string_view value, std::uint64_t& output) {
    if (value.empty()) return false;
    const auto result = std::from_chars(value.data(), value.data() + value.size(), output);
    return result.ec == std::errc{} && result.ptr == value.data() + value.size();
}

bool parse_header(std::string_view line, std::uint64_t& sequence, std::uint64_t& length,
                  std::uint32_t& checksum, bool with_sequence) {
    std::istringstream input{std::string(line)};
    std::string first;
    std::string second;
    std::string third;
    std::string extra;
    if (with_sequence) {
        if (!(input >> first >> second >> third) || (input >> extra) ||
            !parse_u64(first, sequence) || !parse_u64(second, length)) return false;
    } else {
        if (!(input >> first >> second) || (input >> extra) || !parse_u64(first, length)) return false;
        third = std::move(second);
    }
    std::uint64_t checksum64 = 0;
    if (!parse_u64(third, checksum64) || checksum64 > std::numeric_limits<std::uint32_t>::max()) return false;
    checksum = static_cast<std::uint32_t>(checksum64);
    return length <= kMaxRecordSize;
}

void replay_command(commands::CommandDispatcher& dispatcher, std::string_view payload) {
    const auto command = parse_encoded_command(payload);
    const std::string response = dispatcher.execute_persisted(command);
    if (!response.empty() && response.front() == '-') {
        throw std::runtime_error("persistence replay rejected a command: " + response);
    }
}

std::string score_string(double score) {
    char buffer[64];
    const auto result = std::to_chars(buffer, buffer + sizeof(buffer), score,
                                      std::chars_format::general);
    if (result.ec != std::errc{}) throw std::runtime_error("cannot encode snapshot score");
    return {buffer, result.ptr};
}

std::vector<protocol::Command> snapshot_commands(storage::Database& database) {
    std::vector<protocol::Command> commands;
    for (const auto& entry : database.snapshot()) {
        if (const auto* value = std::get_if<std::string>(&entry.value)) {
            commands.push_back({"SET", entry.key, *value});
        } else if (const auto* fields = std::get_if<storage::Database::SnapshotEntry::HashFields>(&entry.value)) {
            for (const auto& [field, value] : *fields) commands.push_back({"HSET", entry.key, field, value});
        } else {
            const auto& members = std::get<storage::Database::SnapshotEntry::SortedMembers>(entry.value);
            for (const auto& [score, member] : members) {
                commands.push_back({"ZADD", entry.key, score_string(score), member});
            }
        }
        if (entry.expires_at_ms) {
            commands.push_back({"PEXPIREAT", entry.key, std::to_string(*entry.expires_at_ms)});
        }
    }
    commands.push_back({"__REPL_OFFSET", std::to_string(database.replication_offset())});
    return commands;
}

}  // namespace

PersistenceManager::PersistenceManager(std::filesystem::path directory, FsyncPolicy policy)
    : directory_(std::move(directory)), aof_path_(directory_ / "appendonly.aof"),
      snapshot_path_(directory_ / "snapshot.rdb"), policy_(policy) {
    std::filesystem::create_directories(directory_);
}

PersistenceManager::~PersistenceManager() {
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
    }
    changed_.notify_all();
    if (sync_thread_.joinable()) sync_thread_.join();
    if (snapshot_thread_.joinable()) snapshot_thread_.join();
    {
        std::lock_guard lock(mutex_);
        if (aof_fd_ >= 0) {
            if (dirty_ && policy_ != FsyncPolicy::Never) (void)::fdatasync(aof_fd_);
            (void)::close(aof_fd_);
            aof_fd_ = -1;
        }
    }
}

void PersistenceManager::recover(storage::Database& database,
                                 commands::CommandDispatcher& dispatcher) {
    std::lock_guard lock(mutex_);
    if (aof_fd_ >= 0) throw std::logic_error("persistence recovery can only run once");
    database.set_replaying(true);
    aof_record_offsets_.clear();

    aof_fd_ = ::open(aof_path_.c_str(), O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (aof_fd_ < 0) throw std::runtime_error("cannot open append-only file: " + std::string(std::strerror(errno)));
    if (::flock(aof_fd_, LOCK_EX | LOCK_NB) < 0) {
        throw std::runtime_error("data directory is already in use or append-only file cannot be locked: " +
                                 std::string(std::strerror(errno)));
    }
    if (std::filesystem::file_size(aof_path_) == 0) {
        write_all(aof_fd_, std::string(kAofMagic) + "\n");
        dirty_ = true;
        if (policy_ == FsyncPolicy::Always) sync_locked();
    }

    std::uint64_t snapshot_sequence = 0;
    if (std::filesystem::exists(snapshot_path_)) {
        std::ifstream snapshot(snapshot_path_, std::ios::binary);
        std::string header;
        if (!read_line(snapshot, header) || !header.starts_with(kSnapshotMagic) ||
            !parse_u64(std::string_view(header).substr(kSnapshotMagic.size()), snapshot_sequence)) {
            throw std::runtime_error("corrupt snapshot header");
        }
        while (true) {
            std::string frame;
            if (!read_line(snapshot, frame)) {
                if (snapshot.eof() && frame.empty()) break;
                throw std::runtime_error("truncated snapshot frame header");
            }
            std::uint64_t length = 0;
            std::uint64_t unused_sequence = 0;
            std::uint32_t checksum = 0;
            if (!parse_header(frame, unused_sequence, length, checksum, false)) throw std::runtime_error("corrupt snapshot frame header");
            const auto payload_start = snapshot.tellg();
            const auto snapshot_size = std::filesystem::file_size(snapshot_path_);
            const auto payload_offset = payload_start < 0 ? 0U : static_cast<std::uint64_t>(payload_start);
            if (payload_start < 0 || payload_offset > snapshot_size || length > snapshot_size - payload_offset) {
                throw std::runtime_error("truncated snapshot payload");
            }
            std::string payload(static_cast<std::size_t>(length), '\0');
            snapshot.read(payload.data(), static_cast<std::streamsize>(payload.size()));
            if (static_cast<std::size_t>(snapshot.gcount()) != payload.size()) throw std::runtime_error("truncated snapshot payload");
            if (crc32(payload) != checksum) throw std::runtime_error("snapshot checksum mismatch");
            replay_command(dispatcher, payload);
        }
    }

    std::ifstream aof(aof_path_, std::ios::binary);
    std::string magic;
    if (!read_line(aof, magic) || magic != kAofMagic) throw std::runtime_error("corrupt append-only file header");
    std::uint64_t last_sequence = 0;
    std::uint64_t expected_sequence = 0;
    while (true) {
        const auto frame_offset_pos = aof.tellg();
        if (frame_offset_pos < 0) break;
        const auto frame_offset = static_cast<std::uint64_t>(frame_offset_pos);
        std::string frame;
        if (!read_line(aof, frame)) {
            if (aof.eof() && frame.empty()) break;
            std::filesystem::resize_file(aof_path_, frame_offset);
            break;
        }
        std::uint64_t sequence = 0;
        std::uint64_t length = 0;
        std::uint32_t checksum = 0;
        if (!parse_header(frame, sequence, length, checksum, true)) {
            throw std::runtime_error("corrupt append-only record header or sequence");
        }
        const auto payload_start = aof.tellg();
        const auto aof_size = std::filesystem::file_size(aof_path_);
        const auto payload_offset = payload_start < 0 ? 0U : static_cast<std::uint64_t>(payload_start);
        if (payload_start < 0 || payload_offset > aof_size || length > aof_size - payload_offset) {
            std::filesystem::resize_file(aof_path_, frame_offset);
            break;
        }
        std::string payload(static_cast<std::size_t>(length), '\0');
        aof.read(payload.data(), static_cast<std::streamsize>(payload.size()));
        if (static_cast<std::size_t>(aof.gcount()) != payload.size()) {
            std::filesystem::resize_file(aof_path_, frame_offset);
            break;
        }
        if (crc32(payload) != checksum) throw std::runtime_error("append-only record checksum mismatch");
        if (sequence <= last_sequence) throw std::runtime_error("corrupt append-only record sequence");
        if (expected_sequence == 0) {
            expected_sequence = sequence > snapshot_sequence ? snapshot_sequence + 1 : 1;
        }
        if (sequence != expected_sequence) throw std::runtime_error("append-only sequence gap detected");
        if (sequence > snapshot_sequence) replay_command(dispatcher, payload);
        aof_record_offsets_.emplace_back(sequence, frame_offset);
        last_sequence = sequence;
        if (expected_sequence != std::numeric_limits<std::uint64_t>::max()) ++expected_sequence;
    }
    sequence_ = std::max(last_sequence, snapshot_sequence);
    database.set_replaying(false);
    for (const auto& key : database.take_evicted_keys()) append_locked({"DEL", key});
    aof.close();
    if (policy_ == FsyncPolicy::EverySecond) sync_thread_ = std::thread([this] { sync_loop(); });
    (void)database;
}

std::string PersistenceManager::execute_write(
    const protocol::Command& command, const std::function<bool()>& validate,
    const std::function<std::string()>& apply, const protocol::Command* journal_command,
    const std::function<std::vector<std::string>()>& take_evicted,
    const std::function<void()>& after_commit) {
    std::lock_guard lock(mutex_);
    if (failed_) throw std::runtime_error(failure_message_);
    if (!validate()) return apply();
    const off_t start_offset = ::lseek(aof_fd_, 0, SEEK_END);
    if (start_offset < 0) throw std::runtime_error("cannot seek append-only file");
    const auto old_sequence = sequence_;
    try {
        append_locked(journal_command == nullptr ? command : *journal_command);
    } catch (const std::length_error&) {
        throw;
    } catch (const std::exception& error) {
        failed_ = true;
        failure_message_ = std::string("persistence append failed: ") + error.what();
        changed_.notify_all();
        throw;
    }
    const auto rollback = [&] {
        if (::ftruncate(aof_fd_, start_offset) < 0) {
            failed_ = true;
            failure_message_ = "cannot roll back append-only command";
            throw std::runtime_error(failure_message_);
        }
        sequence_ = old_sequence;
        while (!aof_record_offsets_.empty() && aof_record_offsets_.back().first > old_sequence) {
            aof_record_offsets_.pop_back();
        }
        dirty_ = true;
        if (policy_ == FsyncPolicy::Always) {
            try { sync_locked(); }
            catch (const std::exception& error) {
                failed_ = true;
                failure_message_ = std::string("append-only rollback sync failed: ") + error.what();
                throw std::runtime_error(failure_message_);
            }
        }
    };
    bool apply_started = false;
    try {
        apply_started = true;
        const auto response = apply();
        if (!response.empty() && response.front() == '-') {
            rollback();
            return response;
        }
        if (take_evicted) {
            for (const auto& key : take_evicted()) append_locked({"DEL", key});
        }
        if (after_commit) after_commit();
        return response;
    } catch (...) {
        if (sequence_ != old_sequence) {
            rollback();
        }
        if (apply_started) {
            failed_ = true;
            failure_message_ = "write application failed after its AOF record was appended; restart for recovery";
            changed_.notify_all();
        }
        throw;
    }
}

void PersistenceManager::append_locked(const protocol::Command& command) {
    if (aof_fd_ < 0) throw std::logic_error("persistence is not recovered");
    const auto payload = encode_command(command);
    if (payload.size() > kMaxRecordSize) throw std::length_error("append-only command exceeds record size limit");
    if (sequence_ == std::numeric_limits<std::uint64_t>::max()) {
        throw std::overflow_error("append-only sequence exhausted");
    }
    const std::uint64_t next_sequence = sequence_ + 1;
    const auto header = frame_header(next_sequence, payload);
    const off_t offset = ::lseek(aof_fd_, 0, SEEK_END);
    if (offset < 0) throw std::runtime_error("cannot seek append-only file");
    aof_record_offsets_.reserve(aof_record_offsets_.size() + 1);
    try {
        write_all(aof_fd_, header);
        write_all(aof_fd_, payload);
        aof_record_offsets_.emplace_back(next_sequence, static_cast<std::uint64_t>(offset));
        dirty_ = true;
        if (policy_ == FsyncPolicy::Always) sync_locked();
        sequence_ = next_sequence;
        changed_.notify_all();
    } catch (...) {
        if (!aof_record_offsets_.empty() && aof_record_offsets_.back().first == next_sequence) {
            aof_record_offsets_.pop_back();
        }
        (void)::ftruncate(aof_fd_, offset);
        throw;
    }
}

void PersistenceManager::sync_locked() {
    if (aof_fd_ >= 0 && dirty_) {
        if (::fdatasync(aof_fd_) < 0) throw std::runtime_error("fdatasync failed: " + std::string(std::strerror(errno)));
        dirty_ = false;
    }
}

void PersistenceManager::sync_loop() {
    std::unique_lock lock(mutex_);
    while (!stopping_) {
        changed_.wait_for(lock, std::chrono::seconds(1), [this] { return stopping_ || failed_; });
        if (stopping_) break;
        if (failed_) return;
        try { sync_locked(); }
        catch (const std::exception& error) {
            failed_ = true;
            failure_message_ = std::string("persistence sync failed: ") + error.what();
        }
    }
}

PersistenceManager::ReplicationBatch PersistenceManager::replication_batch(
    std::uint64_t after_sequence, std::size_t max_commands, std::size_t max_bytes) {
    std::lock_guard lock(mutex_);
    if (failed_) throw std::runtime_error(failure_message_);
    ReplicationBatch batch;
    batch.current_sequence = sequence_;
    if (max_commands == 0 || max_bytes == 0 || after_sequence >= sequence_) return batch;

    const std::uint64_t first_wanted = after_sequence + 1;
    const auto first = std::lower_bound(aof_record_offsets_.begin(), aof_record_offsets_.end(),
        first_wanted, [](const auto& record, std::uint64_t sequence) {
            return record.first < sequence;
        });
    if (first == aof_record_offsets_.end()) {
        throw std::runtime_error("replica offset is older than retained primary AOF history");
    }
    std::ifstream input(aof_path_, std::ios::binary);
    if (!input) throw std::runtime_error("cannot open primary AOF for replication");
    std::size_t collected_bytes = 0;
    std::uint64_t expected_sequence = first_wanted;
    for (auto record = first; record != aof_record_offsets_.end(); ++record) {
        if (batch.commands.size() >= max_commands) break;
        if (record->first != expected_sequence) {
            throw std::runtime_error("primary AOF no longer contains the requested replication sequence");
        }
        std::string frame;
        input.seekg(static_cast<std::streamoff>(record->second));
        if (!read_line(input, frame)) throw std::runtime_error("cannot read primary AOF replication frame");
        std::uint64_t sequence = 0;
        std::uint64_t length = 0;
        std::uint32_t checksum = 0;
        if (!parse_header(frame, sequence, length, checksum, true)) {
            throw std::runtime_error("cannot replicate corrupt AOF frame header");
        }
        if (sequence != record->first || sequence != expected_sequence) {
            throw std::runtime_error("cannot replicate AOF sequence gap");
        }
        if (expected_sequence != std::numeric_limits<std::uint64_t>::max()) ++expected_sequence;
        const bool exceeds_batch = length > max_bytes ||
            collected_bytes > max_bytes - std::min(max_bytes, static_cast<std::size_t>(length));
        if (exceeds_batch) {
            if (batch.commands.empty() && length > kMaxReplicationRecordSize) {
                throw std::runtime_error("replication command exceeds maximum record size");
            }
            if (!batch.commands.empty()) break;
        }
        std::string payload(static_cast<std::size_t>(length), '\0');
        input.read(payload.data(), static_cast<std::streamsize>(payload.size()));
        if (static_cast<std::size_t>(input.gcount()) != payload.size()) {
            throw std::runtime_error("cannot replicate truncated AOF frame");
        }
        if (crc32(payload) != checksum) throw std::runtime_error("cannot replicate AOF checksum mismatch");
        batch.commands.push_back(parse_encoded_command(payload));
        collected_bytes += static_cast<std::size_t>(length);
    }
    return batch;
}

void PersistenceManager::write_snapshot(storage::Database& database) {
    std::lock_guard lock(mutex_);
    if (failed_) throw std::runtime_error(failure_message_);
    const auto commands = snapshot_commands(database);
    const auto temporary = snapshot_path_.string() + ".tmp";
    int fd = ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) throw std::runtime_error("cannot create snapshot temporary file: " + std::string(std::strerror(errno)));
    try {
        const auto header = std::string(kSnapshotMagic) + std::to_string(sequence_) + "\n";
        write_all(fd, header);
        for (const auto& command : commands) {
            const auto payload = encode_command(command);
            if (payload.size() > kMaxRecordSize) throw std::length_error("snapshot command exceeds record size limit");
            write_all(fd, snapshot_frame_header(payload));
            write_all(fd, payload);
        }
        if (::fsync(fd) < 0) throw std::runtime_error("snapshot fsync failed: " + std::string(std::strerror(errno)));
        if (::close(fd) < 0) {
            const int error = errno;
            fd = -1;
            throw std::runtime_error("snapshot close failed: " + std::string(std::strerror(error)));
        }
        fd = -1;
        if (::rename(temporary.c_str(), snapshot_path_.c_str()) < 0) {
            throw std::runtime_error("snapshot rename failed: " + std::string(std::strerror(errno)));
        }
        const int directory_fd = ::open(directory_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (directory_fd < 0) throw std::runtime_error("cannot open snapshot directory for sync: " + std::string(std::strerror(errno)));
        const int sync_result = ::fsync(directory_fd);
        const int sync_error = errno;
        (void)::close(directory_fd);
        if (sync_result < 0) throw std::runtime_error("snapshot directory fsync failed: " + std::string(std::strerror(sync_error)));
    } catch (...) {
        if (fd >= 0) (void)::close(fd);
        (void)::unlink(temporary.c_str());
        throw;
    }
}

void PersistenceManager::start_periodic_snapshots(storage::Database& database,
                                                   std::chrono::seconds interval) {
    if (interval <= std::chrono::seconds::zero()) throw std::invalid_argument("snapshot interval must be positive");
    if (snapshot_thread_.joinable()) throw std::logic_error("snapshot worker already started");
    snapshot_thread_ = std::thread([this, &database, interval] { snapshot_loop(database, interval); });
}

void PersistenceManager::snapshot_loop(storage::Database& database,
                                      std::chrono::seconds interval) {
    std::unique_lock lock(mutex_);
    while (!changed_.wait_for(lock, interval, [this] { return stopping_; })) {
        lock.unlock();
        try { write_snapshot(database); }
        catch (const std::exception& error) {
            std::lock_guard failure_lock(mutex_);
            failed_ = true;
            failure_message_ = std::string("snapshot failed: ") + error.what();
        }
        lock.lock();
        if (failed_) return;
    }
}

}  // namespace flashdb::persistence
