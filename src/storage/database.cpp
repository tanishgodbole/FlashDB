#include "flashdb/storage/database.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <limits>
#include <iterator>
#include <mutex>
#include <shared_mutex>
#include <system_error>

namespace flashdb::storage {
namespace {

constexpr std::size_t kEntryOverhead = 64;
constexpr std::size_t kHashFieldOverhead = 32;
constexpr std::size_t kSortedMemberOverhead = 32;

long long parse_integer_value(const std::string& value) {
    long long result = 0;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    if (value.empty() || parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size()) {
        throw std::invalid_argument("value is not an integer");
    }
    return result;
}

void validate_addition(long long current, long long delta) {
    if ((delta > 0 && current > std::numeric_limits<long long>::max() - delta) ||
        (delta < 0 && current < std::numeric_limits<long long>::min() - delta)) {
        throw std::overflow_error("increment or decrement would overflow");
    }
}

std::size_t string_bytes(std::string_view key, std::string_view value) {
    return kEntryOverhead + key.size() + value.size();
}

void adjust_memory(std::atomic<std::size_t>& usage, std::size_t before, std::size_t after) {
    if (after > before) usage.fetch_add(after - before, std::memory_order_relaxed);
    else if (before > after) usage.fetch_sub(before - after, std::memory_order_relaxed);
}

}  // namespace

std::size_t Database::shard_index(std::string_view key) {
    return std::hash<std::string_view>{}(key) % kShardCount;
}

Database::Shard& Database::shard_for(std::string_view key) { return shards_[shard_index(key)]; }
const Database::Shard& Database::shard_for(std::string_view key) const { return shards_[shard_index(key)]; }

std::int64_t Database::now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

bool Database::is_expired(const Entry& entry, std::int64_t now) {
    return entry.expires_at_ms.has_value() && *entry.expires_at_ms <= now;
}

void Database::touch_lru(const Shard& shard, std::string_view key) const {
    std::lock_guard lock(shard.lru_mutex);
    const std::string owned_key(key);
    auto* position = shard.lru_positions.find(owned_key);
    if (position == nullptr) {
        shard.lru_order.emplace_front(owned_key);
        try {
            shard.lru_positions.insert_or_assign(owned_key, shard.lru_order.begin());
        } catch (...) {
            shard.lru_order.pop_front();
            throw;
        }
    } else {
        shard.lru_order.splice(shard.lru_order.begin(), shard.lru_order, *position);
        *position = shard.lru_order.begin();
    }
    if (const Entry* entry = shard.values.find(owned_key); entry != nullptr) {
        entry->last_access = access_clock_.fetch_add(1, std::memory_order_relaxed) + 1;
    }
}

void Database::remove_key_locked(Shard& shard, std::string_view key, bool evicted) {
    Entry* entry = shard.values.find(std::string(key));
    if (entry == nullptr) return;
    const std::string owned_key(key);
    if (evicted) {
        std::lock_guard queue_lock(evicted_queue_mutex_);
        evicted_queue_.push_back(owned_key);
    }
    {
        std::lock_guard lru_lock(shard.lru_mutex);
        if (auto* position = shard.lru_positions.find(owned_key); position != nullptr) {
            shard.lru_order.erase(*position);
            shard.lru_positions.erase(owned_key);
        }
    }
    const auto bytes = entry->memory_bytes;
    (void)shard.values.erase(owned_key);
    used_memory_bytes_.fetch_sub(bytes, std::memory_order_relaxed);
    if (evicted) evicted_keys_.fetch_add(1, std::memory_order_relaxed);
}

void Database::purge_if_expired(std::string_view key) {
    auto& shard = shard_for(key);
    std::unique_lock lock(shard.mutex);
    Entry* entry = shard.values.find(std::string(key));
    if (entry != nullptr && is_expired(*entry, now_ms())) {
        remove_key_locked(shard, key);
        expired_keys_.fetch_add(1, std::memory_order_relaxed);
    }
}

void Database::set(std::string key, std::string value) {
    auto& shard = shard_for(key);
    const auto key_view = std::string_view(key);
    std::size_t old_bytes = 0;
    {
        std::unique_lock lock(shard.mutex);
        Entry* existing = shard.values.find(key);
        if (existing != nullptr && is_expired(*existing, now_ms())) {
            remove_key_locked(shard, key);
            expired_keys_.fetch_add(1, std::memory_order_relaxed);
            existing = nullptr;
        }
        if (existing != nullptr) old_bytes = existing->memory_bytes;
        Entry replacement{Value(std::in_place_type<std::string>, std::move(value)),
                          std::nullopt, 0, 0};
        const auto* string = std::get_if<std::string>(&replacement.value);
        replacement.memory_bytes = string_bytes(key_view, *string);
        auto [stored, inserted] = shard.values.insert_or_assign(key, std::move(replacement));
        (void)inserted;
        adjust_memory(used_memory_bytes_, old_bytes, stored->memory_bytes);
        touch_lru(shard, key);
    }
    enforce_memory_limit();
}

std::optional<std::string> Database::get(std::string_view key) const {
    const auto& shard = shard_for(key);
    std::shared_lock lock(shard.mutex);
    const Entry* entry = shard.values.find(std::string(key));
    if (entry == nullptr) return std::nullopt;
    if (is_expired(*entry, now_ms())) {
        lock.unlock();
        const_cast<Database*>(this)->purge_if_expired(key);
        return std::nullopt;
    }
    touch_lru(shard, key);
    const auto* string = std::get_if<std::string>(&entry->value);
    if (string == nullptr) throw WrongTypeError();
    return *string;
}

std::size_t Database::erase(const std::vector<std::string>& keys) {
    std::array<bool, kShardCount> needed{};
    for (const auto& key : keys) needed[shard_index(key)] = true;
    std::vector<std::unique_lock<std::shared_mutex>> locks;
    locks.reserve(kShardCount);
    for (std::size_t i = 0; i < kShardCount; ++i) {
        if (needed[i]) locks.emplace_back(shards_[i].mutex);
    }
    std::size_t deleted = 0;
    for (const auto& key : keys) {
        auto& shard = shards_[shard_index(key)];
        Entry* entry = shard.values.find(key);
        if (entry != nullptr && is_expired(*entry, now_ms())) {
            remove_key_locked(shard, key);
            expired_keys_.fetch_add(1, std::memory_order_relaxed);
        } else if (entry != nullptr) {
            remove_key_locked(shard, key);
            ++deleted;
        }
    }
    return deleted;
}

bool Database::exists(std::string_view key) const {
    const auto& shard = shard_for(key);
    std::shared_lock lock(shard.mutex);
    const Entry* entry = shard.values.find(std::string(key));
    if (entry == nullptr) return false;
    if (is_expired(*entry, now_ms())) {
        lock.unlock();
        const_cast<Database*>(this)->purge_if_expired(key);
        return false;
    }
    touch_lru(shard, key);
    return true;
}

long long Database::increment(std::string_view key, long long delta) {
    auto& shard = shard_for(key);
    long long updated = 0;
    {
        std::unique_lock lock(shard.mutex);
        Entry* entry = shard.values.find(std::string(key));
        if (entry != nullptr && is_expired(*entry, now_ms())) {
            remove_key_locked(shard, key);
            expired_keys_.fetch_add(1, std::memory_order_relaxed);
            entry = nullptr;
        }
        if (entry == nullptr) {
            const std::string initial = std::to_string(delta);
            Entry created{Value(std::in_place_type<std::string>, initial), std::nullopt,
                          string_bytes(key, initial), 0};
            auto [stored, inserted] = shard.values.insert_or_assign(std::string(key), std::move(created));
            (void)inserted;
            used_memory_bytes_.fetch_add(stored->memory_bytes, std::memory_order_relaxed);
            updated = delta;
        } else {
            auto* string = std::get_if<std::string>(&entry->value);
            if (string == nullptr) throw WrongTypeError();
            const long long current = parse_integer_value(*string);
            validate_addition(current, delta);
            updated = current + delta;
            const auto old_bytes = entry->memory_bytes;
            *string = std::to_string(updated);
            entry->memory_bytes = string_bytes(key, *string);
            adjust_memory(used_memory_bytes_, old_bytes, entry->memory_bytes);
        }
        touch_lru(shard, key);
    }
    enforce_memory_limit();
    return updated;
}

void Database::validate_increment(std::string_view key, long long delta) const {
    const auto& shard = shard_for(key);
    std::shared_lock lock(shard.mutex);
    const Entry* entry = shard.values.find(std::string(key));
    if (entry == nullptr || is_expired(*entry, now_ms())) return;
    const auto* string = std::get_if<std::string>(&entry->value);
    if (string == nullptr) throw WrongTypeError();
    validate_addition(parse_integer_value(*string), delta);
}

void Database::validate_hash_type(std::string_view key) const {
    const auto& shard = shard_for(key);
    std::shared_lock lock(shard.mutex);
    const Entry* entry = shard.values.find(std::string(key));
    if (entry != nullptr && !is_expired(*entry, now_ms()) && !std::holds_alternative<HashValue>(entry->value)) {
        throw WrongTypeError();
    }
}

void Database::validate_sorted_set_type(std::string_view key) const {
    const auto& shard = shard_for(key);
    std::shared_lock lock(shard.mutex);
    const Entry* entry = shard.values.find(std::string(key));
    if (entry != nullptr && !is_expired(*entry, now_ms()) && !std::holds_alternative<SortedSetValue>(entry->value)) {
        throw WrongTypeError();
    }
}

std::size_t Database::hash_set(
    std::string_view key, const std::vector<std::pair<std::string, std::string>>& fields) {
    auto& shard = shard_for(key);
    std::size_t added = 0;
    {
        std::unique_lock lock(shard.mutex);
        Entry* entry = shard.values.find(std::string(key));
        if (entry != nullptr && is_expired(*entry, now_ms())) {
            remove_key_locked(shard, key);
            expired_keys_.fetch_add(1, std::memory_order_relaxed);
            entry = nullptr;
        }
        if (entry == nullptr) {
            Entry created{Value(std::in_place_type<HashValue>), std::nullopt, kEntryOverhead + key.size(), 0};
            auto [stored, inserted] = shard.values.insert_or_assign(std::string(key), std::move(created));
            (void)inserted;
            entry = stored;
            used_memory_bytes_.fetch_add(entry->memory_bytes, std::memory_order_relaxed);
        }
        auto* hash = std::get_if<HashValue>(&entry->value);
        if (hash == nullptr) throw WrongTypeError();
        for (const auto& [field, field_value] : fields) {
            const std::string* previous = hash->fields.find(field);
            const std::size_t old_value_size = previous == nullptr ? 0 : previous->size();
            const std::size_t old_bytes = entry->memory_bytes;
            hash->fields.insert_or_assign(field, field_value);
            if (previous == nullptr) {
                entry->memory_bytes += field.size() + field_value.size() + kHashFieldOverhead;
                ++added;
            } else {
                entry->memory_bytes = entry->memory_bytes - old_value_size + field_value.size();
            }
            adjust_memory(used_memory_bytes_, old_bytes, entry->memory_bytes);
        }
        touch_lru(shard, key);
    }
    enforce_memory_limit();
    return added;
}

std::optional<std::string> Database::hash_get(std::string_view key, std::string_view field) const {
    const auto& shard = shard_for(key);
    std::shared_lock lock(shard.mutex);
    const Entry* entry = shard.values.find(std::string(key));
    if (entry == nullptr) return std::nullopt;
    if (is_expired(*entry, now_ms())) {
        lock.unlock();
        const_cast<Database*>(this)->purge_if_expired(key);
        return std::nullopt;
    }
    touch_lru(shard, key);
    const auto* hash = std::get_if<HashValue>(&entry->value);
    if (hash == nullptr) throw WrongTypeError();
    const auto* result = hash->fields.find(std::string(field));
    if (result == nullptr) return std::nullopt;
    return *result;
}

std::vector<std::pair<std::string, std::string>> Database::hash_get_all(std::string_view key) const {
    std::vector<std::pair<std::string, std::string>> result;
    const auto& shard = shard_for(key);
    std::shared_lock lock(shard.mutex);
    const Entry* entry = shard.values.find(std::string(key));
    if (entry == nullptr) return result;
    if (is_expired(*entry, now_ms())) {
        lock.unlock();
        const_cast<Database*>(this)->purge_if_expired(key);
        return result;
    }
    touch_lru(shard, key);
    const auto* hash = std::get_if<HashValue>(&entry->value);
    if (hash == nullptr) throw WrongTypeError();
    result.reserve(hash->fields.size());
    hash->fields.for_each([&](const std::string& field, const std::string& field_value) {
        result.emplace_back(field, field_value);
    });
    return result;
}

std::size_t Database::sorted_set_add(
    std::string_view key, const std::vector<std::pair<double, std::string>>& members) {
    auto& shard = shard_for(key);
    std::size_t added = 0;
    {
        std::unique_lock lock(shard.mutex);
        Entry* entry = shard.values.find(std::string(key));
        if (entry != nullptr && is_expired(*entry, now_ms())) {
            remove_key_locked(shard, key);
            expired_keys_.fetch_add(1, std::memory_order_relaxed);
            entry = nullptr;
        }
        if (entry == nullptr) {
            Entry created{Value(std::in_place_type<SortedSetValue>), std::nullopt,
                          kEntryOverhead + key.size(), 0};
            auto [stored, inserted] = shard.values.insert_or_assign(std::string(key), std::move(created));
            (void)inserted;
            entry = stored;
            used_memory_bytes_.fetch_add(entry->memory_bytes, std::memory_order_relaxed);
        }
        auto* sorted_set = std::get_if<SortedSetValue>(&entry->value);
        if (sorted_set == nullptr) throw WrongTypeError();
        for (const auto& [score, member] : members) {
            const bool is_new = !sorted_set->members.score(member).has_value();
            if (sorted_set->members.upsert(score, member)) {
                ++added;
                entry->memory_bytes += member.size() + sizeof(double) + kSortedMemberOverhead;
                used_memory_bytes_.fetch_add(member.size() + sizeof(double) + kSortedMemberOverhead,
                                             std::memory_order_relaxed);
            } else if (!is_new) {
                // Existing members retain the same estimated allocation.
            }
        }
        touch_lru(shard, key);
    }
    enforce_memory_limit();
    return added;
}

std::vector<SkipList::Item> Database::sorted_set_range(
    std::string_view key, long long start, long long stop) const {
    const auto& shard = shard_for(key);
    std::shared_lock lock(shard.mutex);
    const Entry* entry = shard.values.find(std::string(key));
    if (entry == nullptr) return {};
    if (is_expired(*entry, now_ms())) {
        lock.unlock();
        const_cast<Database*>(this)->purge_if_expired(key);
        return {};
    }
    touch_lru(shard, key);
    const auto* sorted_set = std::get_if<SortedSetValue>(&entry->value);
    if (sorted_set == nullptr) throw WrongTypeError();
    return sorted_set->members.range(start, stop);
}

std::optional<double> Database::sorted_set_score(std::string_view key, std::string_view member) const {
    const auto& shard = shard_for(key);
    std::shared_lock lock(shard.mutex);
    const Entry* entry = shard.values.find(std::string(key));
    if (entry == nullptr) return std::nullopt;
    if (is_expired(*entry, now_ms())) {
        lock.unlock();
        const_cast<Database*>(this)->purge_if_expired(key);
        return std::nullopt;
    }
    touch_lru(shard, key);
    const auto* sorted_set = std::get_if<SortedSetValue>(&entry->value);
    if (sorted_set == nullptr) throw WrongTypeError();
    return sorted_set->members.score(member);
}

bool Database::expire_at(std::string_view key, std::int64_t unix_time_ms) {
    auto& shard = shard_for(key);
    std::unique_lock lock(shard.mutex);
    Entry* entry = shard.values.find(std::string(key));
    if (entry == nullptr) return false;
    const auto now = now_ms();
    if (is_expired(*entry, now)) {
        remove_key_locked(shard, key);
        expired_keys_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    if (unix_time_ms <= now) {
        remove_key_locked(shard, key);
        expired_keys_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }
    entry->expires_at_ms = unix_time_ms;
    touch_lru(shard, key);
    return true;
}

long long Database::ttl_seconds(std::string_view key) {
    auto& shard = shard_for(key);
    std::shared_lock lock(shard.mutex);
    const Entry* entry = shard.values.find(std::string(key));
    if (entry == nullptr) return -2;
    const auto now = now_ms();
    if (is_expired(*entry, now)) {
        lock.unlock();
        purge_if_expired(key);
        return -2;
    }
    touch_lru(shard, key);
    if (!entry->expires_at_ms.has_value()) return -1;
    return static_cast<long long>((*entry->expires_at_ms - now) / 1000);
}

std::size_t Database::expire_due() {
    const auto now = now_ms();
    std::size_t removed = 0;
    for (auto& shard : shards_) {
        std::unique_lock lock(shard.mutex);
        std::vector<std::string> expired;
        shard.values.for_each([&](const std::string& key, const Entry& entry) {
            if (is_expired(entry, now)) expired.push_back(key);
        });
        for (const auto& key : expired) {
            remove_key_locked(shard, key);
            ++removed;
        }
    }
    if (removed != 0) expired_keys_.fetch_add(removed, std::memory_order_relaxed);
    return removed;
}

Database::Info Database::info() {
    (void)expire_due();
    std::vector<std::shared_lock<std::shared_mutex>> locks;
    locks.reserve(kShardCount);
    for (const auto& shard : shards_) locks.emplace_back(shard.mutex);
    Info result;
    for (const auto& shard : shards_) {
        result.keys += shard.values.size();
        shard.values.for_each([&](const std::string&, const Entry& entry) {
            if (std::holds_alternative<std::string>(entry.value)) ++result.string_keys;
            else if (std::holds_alternative<HashValue>(entry.value)) ++result.hash_keys;
            else ++result.sorted_set_keys;
        });
    }
    result.used_memory_bytes = used_memory_bytes_.load(std::memory_order_relaxed);
    result.max_memory_bytes = max_memory_bytes_;
    result.evicted_keys = evicted_keys_.load(std::memory_order_relaxed);
    result.expired_keys = expired_keys_.load(std::memory_order_relaxed);
    return result;
}

std::size_t Database::key_count() {
    (void)expire_due();
    std::vector<std::shared_lock<std::shared_mutex>> locks;
    locks.reserve(kShardCount);
    for (const auto& shard : shards_) locks.emplace_back(shard.mutex);
    std::size_t result = 0;
    for (const auto& shard : shards_) result += shard.values.size();
    return result;
}

std::vector<Database::SnapshotEntry> Database::snapshot() {
    (void)expire_due();
    std::vector<std::shared_lock<std::shared_mutex>> locks;
    locks.reserve(kShardCount);
    for (const auto& shard : shards_) locks.emplace_back(shard.mutex);

    std::vector<SnapshotEntry> result;
    for (const auto& shard : shards_) {
        result.reserve(result.size() + shard.values.size());
        shard.values.for_each([&](const std::string& key, const Entry& stored) {
            SnapshotEntry entry;
            entry.key = key;
            entry.expires_at_ms = stored.expires_at_ms;
            if (const auto* string = std::get_if<std::string>(&stored.value)) {
                entry.value = *string;
            } else if (const auto* hash = std::get_if<HashValue>(&stored.value)) {
                SnapshotEntry::HashFields fields;
                fields.reserve(hash->fields.size());
                hash->fields.for_each([&](const std::string& field, const std::string& value) {
                    fields.emplace_back(field, value);
                });
                entry.value = std::move(fields);
            } else {
                const auto& sorted_set = std::get<SortedSetValue>(stored.value).members;
                SnapshotEntry::SortedMembers members;
                for (const auto& item : sorted_set.range(0, -1)) members.emplace_back(item.score, item.member);
                entry.value = std::move(members);
            }
            result.emplace_back(std::move(entry));
        });
    }
    return result;
}

std::vector<std::string> Database::take_evicted_keys() {
    std::lock_guard lock(evicted_queue_mutex_);
    std::vector<std::string> result;
    result.swap(evicted_queue_);
    return result;
}

void Database::set_replaying(bool replaying) {
    replaying_.store(replaying, std::memory_order_release);
    if (!replaying) enforce_memory_limit();
}

void Database::enforce_memory_limit() {
    if (max_memory_bytes_ == 0 || replaying_.load(std::memory_order_acquire) ||
        !eviction_enabled_.load(std::memory_order_acquire)) return;
    std::lock_guard eviction_lock(eviction_mutex_);
    while (used_memory_bytes_.load(std::memory_order_relaxed) > max_memory_bytes_) {
        if (!evict_lru_one()) break;
    }
}

bool Database::evict_lru_one() {
    struct Candidate {
        std::size_t shard_index{0};
        std::string key;
        std::uint64_t access{0};
        bool present{false};
    } candidate;

    for (std::size_t i = 0; i < kShardCount; ++i) {
        const auto& shard = shards_[i];
        std::shared_lock shard_lock(shard.mutex);
        std::lock_guard lru_lock(shard.lru_mutex);
        if (shard.lru_order.empty()) continue;
        const std::string& key = shard.lru_order.back();
        const Entry* entry = shard.values.find(key);
        if (entry == nullptr) continue;
        if (!candidate.present || entry->last_access < candidate.access) {
            candidate = {i, key, entry->last_access, true};
        }
    }
    if (!candidate.present) return false;

    auto& shard = shards_[candidate.shard_index];
    std::unique_lock shard_lock(shard.mutex);
    {
        std::lock_guard lru_lock(shard.lru_mutex);
        const auto* position = shard.lru_positions.find(candidate.key);
        const Entry* entry = shard.values.find(candidate.key);
        if (position == nullptr || entry == nullptr || shard.lru_order.empty() ||
            *position != std::prev(shard.lru_order.end())) return true;
        if (entry->last_access != candidate.access) return true;
    }
    remove_key_locked(shard, candidate.key, true);
    return true;
}

}  // namespace flashdb::storage
