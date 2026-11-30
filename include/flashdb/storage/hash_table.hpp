#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <utility>
#include <vector>

namespace flashdb::storage {

// Separate-chaining hash table. Lookup/insert/erase are expected O(1), worst
// case O(n); rehash is O(n). Storage is owned by unique_ptr bucket chains.
template <class Key, class Value, class Hash = std::hash<Key>, class Equal = std::equal_to<Key>>
class HashTable {
    struct Node {
        template <class K, class V>
        Node(K&& key_value, V&& mapped_value, std::unique_ptr<Node> next_node)
            : key(std::forward<K>(key_value)), value(std::forward<V>(mapped_value)),
              next(std::move(next_node)) {}

        Key key;
        Value value;
        std::unique_ptr<Node> next;
    };

public:
    explicit HashTable(std::size_t initial_buckets = kMinimumBuckets)
        : buckets_(initial_buckets < kMinimumBuckets ? kMinimumBuckets : initial_buckets) {}

    HashTable(const HashTable&) = delete;
    HashTable& operator=(const HashTable&) = delete;
    HashTable(HashTable&&) noexcept = default;
    HashTable& operator=(HashTable&&) noexcept = default;

    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
    [[nodiscard]] std::size_t bucket_count() const noexcept { return buckets_.size(); }

    [[nodiscard]] Value* find(const Key& key) {
        Node* node = find_node(key);
        return node == nullptr ? nullptr : &node->value;
    }

    [[nodiscard]] const Value* find(const Key& key) const {
        const Node* node = find_node(key);
        return node == nullptr ? nullptr : &node->value;
    }

    template <class K, class V>
    std::pair<Value*, bool> insert_or_assign(K&& key, V&& value) {
        if (Node* existing = find_node(key); existing != nullptr) {
            existing->value = std::forward<V>(value);
            return {&existing->value, false};
        }

        ensure_capacity(size_ + 1);
        const std::size_t bucket = index_for(key, buckets_.size());
        auto node = std::make_unique<Node>(std::forward<K>(key), std::forward<V>(value), nullptr);
        Value* stored = &node->value;
        node->next = std::move(buckets_[bucket]);
        buckets_[bucket] = std::move(node);
        ++size_;
        return {stored, true};
    }

    bool erase(const Key& key) {
        if (buckets_.empty()) return false;
        auto* link = &buckets_[index_for(key, buckets_.size())];
        while (*link != nullptr) {
            if (equal_((*link)->key, key)) {
                auto removed = std::move(*link);
                *link = std::move(removed->next);
                --size_;
                return true;
            }
            link = &((*link)->next);
        }
        return false;
    }

    void clear() {
        buckets_.clear();
        buckets_.resize(kMinimumBuckets);
        size_ = 0;
    }

    template <class Function>
    void for_each(Function&& function) const {
        for (const auto& bucket : buckets_) {
            for (const Node* node = bucket.get(); node != nullptr; node = node->next.get()) {
                function(node->key, node->value);
            }
        }
    }

private:
    static constexpr std::size_t kMinimumBuckets = 8;
    static constexpr std::size_t kMaximumLoadNumerator = 3;
    static constexpr std::size_t kMaximumLoadDenominator = 4;

    [[nodiscard]] std::size_t index_for(const Key& key, std::size_t count) const {
        return hash_(key) % count;
    }

    [[nodiscard]] Node* find_node(const Key& key) {
        if (buckets_.empty()) return nullptr;
        Node* node = buckets_[index_for(key, buckets_.size())].get();
        while (node != nullptr && !equal_(node->key, key)) node = node->next.get();
        return node;
    }

    [[nodiscard]] const Node* find_node(const Key& key) const {
        if (buckets_.empty()) return nullptr;
        const Node* node = buckets_[index_for(key, buckets_.size())].get();
        while (node != nullptr && !equal_(node->key, key)) node = node->next.get();
        return node;
    }

    void ensure_capacity(std::size_t required) {
        if (required * kMaximumLoadDenominator <=
            buckets_.size() * kMaximumLoadNumerator) return;
        rehash(buckets_.size() * 2);
    }

    void rehash(std::size_t new_count) {
        std::vector<std::unique_ptr<Node>> replacement(new_count);
        for (auto& bucket : buckets_) {
            while (bucket != nullptr) {
                auto node = std::move(bucket);
                bucket = std::move(node->next);
                const std::size_t destination = index_for(node->key, new_count);
                node->next = std::move(replacement[destination]);
                replacement[destination] = std::move(node);
            }
        }
        buckets_.swap(replacement);
    }

    std::vector<std::unique_ptr<Node>> buckets_;
    std::size_t size_{0};
    [[no_unique_address]] Hash hash_{};
    [[no_unique_address]] Equal equal_{};
};

}  // namespace flashdb::storage
