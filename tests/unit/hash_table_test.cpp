#include "flashdb/storage/hash_table.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

namespace {
void require(bool value, const char* message) {
    if (!value) { std::cerr << "FAIL: " << message << '\n'; std::exit(1); }
}
struct ConstantHash { std::size_t operator()(const std::string&) const noexcept { return 1; } };
}

int main() {
    using Table = flashdb::storage::HashTable<std::string, int, ConstantHash>;
    Table table(2);
    const auto initial_buckets = table.bucket_count();
    for (int i = 0; i < 1000; ++i) {
        table.insert_or_assign("key-" + std::to_string(i), i);
    }
    require(table.size() == 1000, "inserts counted");
    require(table.bucket_count() > initial_buckets, "table resized");
    for (int i = 0; i < 1000; ++i) {
        const auto* value = table.find("key-" + std::to_string(i));
        require(value != nullptr && *value == i, "collision chain lookup");
    }
    const auto [updated, inserted] = table.insert_or_assign("key-12", 1200);
    require(!inserted && updated != nullptr && *updated == 1200, "existing value updated");
    require(table.erase("key-0"), "head collision erased");
    require(table.erase("key-500"), "middle collision erased");
    require(table.erase("key-999"), "tail collision erased");
    require(!table.erase("missing"), "missing erase reports false");
    require(table.size() == 997, "erase count updated");
    require(table.find("key-0") == nullptr && table.find("key-999") == nullptr, "erased keys absent");
    std::size_t visited = 0;
    table.for_each([&](const std::string&, const int&) { ++visited; });
    require(visited == table.size(), "for_each visits all entries");
    table.clear();
    require(table.empty() && table.bucket_count() == 8, "clear resets table");
    std::cout << "Hash table tests passed\n";
}
