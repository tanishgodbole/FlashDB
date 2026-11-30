#include "flashdb/storage/skip_list.hpp"

#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

namespace {
void require(bool value, const char* message) {
    if (!value) { std::cerr << "FAIL: " << message << '\n'; std::exit(1); }
}
}

int main() {
    flashdb::storage::SkipList list(12345);
    require(list.empty(), "new list is empty");
    require(list.range(0, -1).empty(), "range on empty list is empty");
    require(list.upsert(3.0, "c"), "first member is added");
    require(list.upsert(1.0, "a"), "lower score is added");
    require(list.upsert(2.0, "b"), "middle score is added");
    require(list.upsert(2.0, "b-tie"), "tied score is added");
    require(!list.upsert(2.0, "b"), "same score update is not a new member");
    require(!list.upsert(4.0, "b"), "score change is not a new member");
    require(list.size() == 4, "score update preserves member count");

    const auto ordered = list.range(0, -1);
    require(ordered.size() == 4, "full rank range size");
    require(ordered[0].member == "a" && ordered[1].member == "b-tie" &&
            ordered[2].member == "c" && ordered[3].member == "b",
            "order is score then member");
    require(ordered[1].score == 2.0 && ordered[3].score == 4.0, "updated scores are ordered");
    require(list.range(0, 0).size() == 1 && list.range(0, 0)[0].member == "a",
            "rank start and stop are inclusive");
    require(list.range(-1, -1).size() == 1 && list.range(-1, -1)[0].member == "b",
            "negative one selects the final rank");
    require(list.range(20, 30).empty(), "out-of-range ranks are empty");
    require(list.score("b").has_value() && *list.score("b") == 4.0, "member index returns updated score");
    require(!list.score("missing").has_value(), "missing member has no score");

    const auto tail = list.range(-2, -1);
    require(tail.size() == 2 && tail[0].member == "c" && tail[1].member == "b", "negative ranks count from end");
    require(list.range(10, 20).empty(), "out of range ranks return empty");
    require(list.range(2, 1).empty(), "reversed range returns empty");
    require(list.erase("b-tie"), "existing member erased");
    require(!list.erase("b-tie"), "erased member cannot be erased twice");

    // Exercise span bookkeeping across many random levels and score updates.
    for (int i = 0; i < 600; ++i) {
        list.upsert(static_cast<double>((i * 37) % 29), "item-" + std::to_string(i));
    }
    auto many = list.range(0, -1);
    require(many.size() == 603, "large list has expected item count");
    for (std::size_t i = 1; i < many.size(); ++i) {
        require(many[i - 1].score < many[i].score ||
                    (many[i - 1].score == many[i].score && many[i - 1].member < many[i].member),
                "large range remains sorted");
    }
    const auto middle = list.range(250, 259);
    require(middle.size() == 10, "rank selection returns requested slice");
    for (std::size_t i = 0; i < middle.size(); ++i) {
        require(middle[i].member == many[250 + i].member, "rank spans select correct nodes");
    }
    for (int i = 0; i < 600; i += 2) require(list.erase("item-" + std::to_string(i)), "erase indexed member");
    many = list.range(0, -1);
    require(many.size() == 303, "bulk erases update list size");
    std::cout << "Skip list tests passed\n";
}
