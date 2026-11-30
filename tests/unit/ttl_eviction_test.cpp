#include "flashdb/storage/database.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

namespace {
void require(bool value, const char* message) {
    if (!value) { std::cerr << "FAIL: " << message << '\n'; std::exit(1); }
}
}

int main() {
    flashdb::storage::Database database(140);
    database.set("a", "1");
    database.set("b", "2");
    require(database.get("a") == "1", "read updates LRU recency");
    database.set("c", "3");
    require(database.exists("a"), "recent key retained under pressure");
    require(!database.exists("b"), "least recently used key evicted");
    require(database.exists("c"), "newly written key retained");
    auto info = database.info();
    require(info.used_memory_bytes <= info.max_memory_bytes, "estimated memory remains within configured limit");
    require(info.evicted_keys == 1, "eviction counter increments once");
    const auto evicted = database.take_evicted_keys();
    require(evicted.size() == 1 && evicted.front() == "b", "eviction queue exposes removed key for persistence");

    flashdb::storage::Database ttl_database;
    ttl_database.set("short-lived", "v");
    require(ttl_database.expire_at("short-lived", 1), "expire_at removes already-due key");
    require(!ttl_database.exists("short-lived"), "expired key is absent on lookup");
    info = ttl_database.info();
    require(info.expired_keys == 1, "expired key counter increments");
    ttl_database.set("expired-del", "v");
    require(ttl_database.expire_at("expired-del", 1), "past deadline accepted and removes key");
    require(ttl_database.erase({"expired-del"}) == 0, "DEL does not count an expired key");

    ttl_database.set("persistent-ttl", "v");
    require(ttl_database.expire_at("persistent-ttl", 4102444800000LL), "future deadline accepted");
    require(ttl_database.ttl_seconds("persistent-ttl") > 0, "positive TTL reported");
    require(ttl_database.ttl_seconds("short-lived") == -2, "expired key reports missing TTL");
    require(ttl_database.ttl_seconds("not-there") == -2, "missing key reports -2 TTL");
    ttl_database.set("permanent", "v");
    require(ttl_database.ttl_seconds("permanent") == -1, "persistent key reports no TTL");

    database.set_replaying(true);
    database.set("replay-key", "larger value that exceeds the configured memory ceiling");
    require(database.exists("replay-key"), "recovery replay defers eviction until replay completes");
    database.set_replaying(false);
    require(database.info().used_memory_bytes <= 140, "memory ceiling enforced after recovery replay");
    std::cout << "TTL and eviction tests passed\n";
}
