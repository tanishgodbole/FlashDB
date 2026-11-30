#pragma once

#include "flashdb/storage/hash_table.hpp"

#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace flashdb::storage {

// Ordered by (score, member). Search/update are expected O(log n), rank-based
// range reads are O(log n + k), and storage is O(n * average_height).
class SkipList {
public:
    struct Item {
        double score;
        std::string member;
    };

    explicit SkipList(std::uint64_t seed = std::random_device{}())
        : head_(0.0, {}, kMaxLevel), random_(seed) {}

    SkipList(const SkipList&) = delete;
    SkipList& operator=(const SkipList&) = delete;
    SkipList(SkipList&&) noexcept = default;
    SkipList& operator=(SkipList&&) noexcept = default;

    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] bool empty() const noexcept { return size_ == 0; }

    // Returns true only when member was newly added; a changed score is updated
    // in place and returns false, matching ZADD's added-member count.
    bool upsert(double score, std::string member) {
        if (!std::isfinite(score)) return false;
        Node* const* found = members_.find(member);
        Node* current = found == nullptr ? nullptr : *found;
        if (current != nullptr && current->score == score) return false;
        const bool added = current == nullptr;

        auto node = std::make_unique<Node>(score, std::move(member), random_level());
        Node* inserted = node.get();
        members_.insert_or_assign(inserted->member, inserted);
        if (current != nullptr) {
            auto update = predecessors(current->score, current->member);
            unlink(current, update);
        }
        insert_node(std::move(node));
        return added;
    }

    bool erase(std::string_view member) {
        Node* const* found = members_.find(std::string(member));
        if (found == nullptr) return false;
        Node* target = *found;
        const std::string key(target->member);
        auto update = predecessors(target->score, target->member);
        unlink(target, update);
        members_.erase(key);
        return true;
    }

    [[nodiscard]] std::optional<double> score(std::string_view member) const {
        const Node* const* found = members_.find(std::string(member));
        if (found == nullptr) return std::nullopt;
        return (*found)->score;
    }

    // start/stop are zero-based, inclusive ranks; negative ranks count from end.
    [[nodiscard]] std::vector<Item> range(long long start, long long stop) const {
        std::vector<Item> result;
        if (size_ == 0) return result;
        const auto count = static_cast<long long>(size_);
        if (start < 0) start += count;
        if (stop < 0) stop += count;
        if (start < 0) start = 0;
        if (stop >= count) stop = count - 1;
        if (start >= count || stop < start) return result;

        const Node* node = select(static_cast<std::size_t>(start));
        result.reserve(static_cast<std::size_t>(stop - start + 1));
        for (long long rank = start; node != nullptr && rank <= stop; ++rank) {
            result.push_back({node->score, node->member});
            node = node->next[0];
        }
        return result;
    }

private:
    static constexpr std::size_t kMaxLevel = 32;
    static constexpr double kPromotionProbability = 0.25;

    struct Node {
        Node(double node_score, std::string node_member, std::size_t height)
            : score(node_score), member(std::move(node_member)), next(height, nullptr), span(height, 0) {}

        double score;
        std::string member;
        std::unique_ptr<Node> next0;
        std::vector<Node*> next;
        std::vector<std::size_t> span;
    };

    [[nodiscard]] static bool less(double lhs_score, std::string_view lhs_member,
                                   double rhs_score, std::string_view rhs_member) {
        return lhs_score < rhs_score || (lhs_score == rhs_score && lhs_member < rhs_member);
    }

    [[nodiscard]] std::size_t random_level() {
        std::size_t level = 1;
        while (level < kMaxLevel && std::generate_canonical<double, 32>(random_) < kPromotionProbability) {
            ++level;
        }
        return level;
    }

    [[nodiscard]] std::array<Node*, kMaxLevel> predecessors(double score, std::string_view member) {
        std::array<Node*, kMaxLevel> update{};
        Node* node = &head_;
        for (std::size_t level = level_; level-- > 0;) {
            while (node->next[level] != nullptr &&
                   less(node->next[level]->score, node->next[level]->member, score, member)) {
                node = node->next[level];
            }
            update[level] = node;
        }
        return update;
    }

    void insert_node(std::unique_ptr<Node> owned) {
        Node* node = owned.get();
        auto update = predecessors(node->score, node->member);
        std::array<std::size_t, kMaxLevel> rank{};
        Node* cursor = &head_;
        for (std::size_t level = level_; level-- > 0;) {
            rank[level] = level + 1 == level_ ? 0 : rank[level + 1];
            while (cursor->next[level] != nullptr &&
                   less(cursor->next[level]->score, cursor->next[level]->member,
                        node->score, node->member)) {
                rank[level] += cursor->span[level];
                cursor = cursor->next[level];
            }
            update[level] = cursor;
        }
        const std::size_t node_level = node->next.size();
        if (node_level > level_) {
            for (std::size_t level = level_; level < node_level; ++level) {
                rank[level] = 0;
                update[level] = &head_;
                head_.span[level] = size_;
            }
            level_ = node_level;
        }

        for (std::size_t level = 0; level < node_level; ++level) {
            const std::size_t distance = rank[0] - rank[level];
            node->next[level] = update[level]->next[level];
            node->span[level] = update[level]->span[level] - distance;
            update[level]->span[level] = distance + 1;
        }
        for (std::size_t level = node_level; level < level_; ++level) ++update[level]->span[level];

        node->next0 = std::move(update[0]->next0);
        update[0]->next0 = std::move(owned);
        update[0]->next[0] = update[0]->next0.get();
        node->next[0] = node->next0.get();
        ++size_;
    }

    void unlink(Node* node, const std::array<Node*, kMaxLevel>& update) {
        for (std::size_t level = 0; level < level_; ++level) {
            if (update[level]->next[level] == node) {
                update[level]->span[level] += node->span[level] - 1;
                update[level]->next[level] = node->next[level];
            } else {
                --update[level]->span[level];
            }
        }
        auto removed = std::move(update[0]->next0);
        update[0]->next0 = std::move(removed->next0);
        update[0]->next[0] = update[0]->next0.get();
        --size_;
        while (level_ > 1 && head_.next[level_ - 1] == nullptr) --level_;
    }

    [[nodiscard]] const Node* select(std::size_t rank) const {
        const Node* node = &head_;
        std::size_t traversed = 0;
        for (std::size_t level = level_; level-- > 0;) {
            while (node->next[level] != nullptr && traversed + node->span[level] <= rank) {
                traversed += node->span[level];
                node = node->next[level];
            }
        }
        return node->next[0];
    }

    Node head_;
    std::size_t size_{0};
    std::size_t level_{1};
    std::mt19937_64 random_;
    HashTable<std::string, Node*> members_;
};

}  // namespace flashdb::storage
