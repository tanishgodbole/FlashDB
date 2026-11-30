#pragma once

#include "flashdb/storage/hash_table.hpp"
#include "flashdb/storage/skip_list.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

namespace flashdb::storage {

class WrongTypeError : public std::runtime_error {
public:
    WrongTypeError() : std::runtime_error("WRONGTYPE Operation against a key holding the wrong kind of value") {}
};

class Database {
    struct HashValue {
        HashTable<std::string, std::string> fields;
    };
    struct SortedSetValue {
        SkipList members;
    };
    using Value = std::variant<std::string, HashValue, SortedSetValue>;

public:
    struct SnapshotEntry {
        using HashFields = std::vector<std::pair<std::string, std::string>>;
        using SortedMembers = std::vector<std::pair<double, std::string>>;
        std::string key;
        std::variant<std::string, HashFields, SortedMembers> value;
        std::optional<std::int64_t> expires_at_ms;
    };

    struct Info {
        std::size_t keys{0};
        std::size_t string_keys{0};
        std::size_t hash_keys{0};
        std::size_t sorted_set_keys{0};
        std::size_t used_memory_bytes{0};
        std::size_t max_memory_bytes{0};
        std::size_t evicted_keys{0};
        std::size_t expired_keys{0};
    };

    explicit Database(std::size_t max_memory_bytes = 0) : max_memory_bytes_(max_memory_bytes) {}

    // Operations synchronize by key-hash stripe; multi-key reads and writes lock
    // all affected stripes in ascending order.
    void set(std::string key, std::string value);
    [[nodiscard]] std::optional<std::string> get(std::string_view key) const;
    [[nodiscard]] std::size_t erase(const std::vector<std::string>& keys);
    [[nodiscard]] bool exists(std::string_view key) const;
    [[nodiscard]] long long increment(std::string_view key, long long delta);
    void validate_increment(std::string_view key, long long delta) const;
    void validate_hash_type(std::string_view key) const;
    void validate_sorted_set_type(std::string_view key) const;
    [[nodiscard]] bool expire_at(std::string_view key, std::int64_t unix_time_ms);
    [[nodiscard]] long long ttl_seconds(std::string_view key);

    [[nodiscard]] std::size_t hash_set(
        std::string_view key, const std::vector<std::pair<std::string, std::string>>& fields);
    [[nodiscard]] std::optional<std::string> hash_get(std::string_view key,
                                                      std::string_view field) const;
    [[nodiscard]] std::vector<std::pair<std::string, std::string>> hash_get_all(
        std::string_view key) const;

    [[nodiscard]] std::size_t sorted_set_add(
        std::string_view key, const std::vector<std::pair<double, std::string>>& members);
    [[nodiscard]] std::vector<SkipList::Item> sorted_set_range(
        std::string_view key, long long start, long long stop) const;
    [[nodiscard]] std::optional<double> sorted_set_score(std::string_view key,
                                                         std::string_view member) const;

    [[nodiscard]] Info info();
    [[nodiscard]] std::size_t key_count();
    [[nodiscard]] std::vector<SnapshotEntry> snapshot();
    [[nodiscard]] std::size_t expire_due();
    [[nodiscard]] std::vector<std::string> take_evicted_keys();
    void set_replaying(bool replaying);
    void set_eviction_enabled(bool enabled) noexcept {
        eviction_enabled_.store(enabled, std::memory_order_release);
    }
    [[nodiscard]] std::uint64_t replication_offset() const noexcept {
        return replication_offset_.load(std::memory_order_acquire);
    }
    void set_replication_offset(std::uint64_t offset) noexcept {
        replication_offset_.store(offset, std::memory_order_release);
    }

private:
    struct Entry {
        Value value;
        std::optional<std::int64_t> expires_at_ms;
        std::size_t memory_bytes{0};
        mutable std::uint64_t last_access{0};
    };

    struct Shard {
        mutable std::shared_mutex mutex;
        HashTable<std::string, Entry> values;
        mutable std::mutex lru_mutex;
        mutable std::list<std::string> lru_order;
        mutable HashTable<std::string, std::list<std::string>::iterator> lru_positions;
    };

    static constexpr std::size_t kShardCount = 64;
    [[nodiscard]] static std::size_t shard_index(std::string_view key);
    [[nodiscard]] Shard& shard_for(std::string_view key);
    [[nodiscard]] const Shard& shard_for(std::string_view key) const;
    void touch_lru(const Shard& shard, std::string_view key) const;
    void remove_key_locked(Shard& shard, std::string_view key, bool evicted = false);
    void purge_if_expired(std::string_view key);
    void enforce_memory_limit();
    [[nodiscard]] bool evict_lru_one();
    [[nodiscard]] static std::int64_t now_ms();
    [[nodiscard]] static bool is_expired(const Entry& entry, std::int64_t now);

    std::array<Shard, kShardCount> shards_;
    const std::size_t max_memory_bytes_;
    std::atomic<std::size_t> used_memory_bytes_{0};
    std::atomic<std::size_t> evicted_keys_{0};
    std::atomic<std::size_t> expired_keys_{0};
    mutable std::atomic<std::uint64_t> access_clock_{0};
    std::atomic<bool> replaying_{false};
    std::atomic<bool> eviction_enabled_{true};
    std::atomic<std::uint64_t> replication_offset_{0};
    std::mutex eviction_mutex_;
    std::mutex evicted_queue_mutex_;
    std::vector<std::string> evicted_queue_;
};

}  // namespace flashdb::storage
