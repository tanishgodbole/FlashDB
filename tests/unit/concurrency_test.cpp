#include "flashdb/concurrency/thread_pool.hpp"
#include "flashdb/storage/database.hpp"

#include <atomic>
#include <cstdlib>
#include <future>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace {
void require(bool value, const char* message) {
    if (!value) { std::cerr << "FAIL: " << message << '\n'; std::exit(1); }
}

void test_thread_pool() {
    flashdb::concurrency::ThreadPool pool(4);
    require(pool.worker_count() == 4, "pool creates requested workers");
    std::atomic<int> executed{0};
    std::vector<std::future<int>> results;
    for (int i = 0; i < 1000; ++i) {
        results.push_back(pool.submit([i, &executed] {
            executed.fetch_add(1, std::memory_order_relaxed);
            return i * i;
        }));
    }
    for (int i = 0; i < 1000; ++i) require(results[static_cast<std::size_t>(i)].get() == i * i, "future carries task result");
    require(executed.load() == 1000, "pool executes each task exactly once");

    auto failure = pool.submit([]() -> int { throw std::runtime_error("task failure"); });
    bool exception_propagated = false;
    try { (void)failure.get(); }
    catch (const std::runtime_error&) { exception_propagated = true; }
    require(exception_propagated, "task exception reaches its future");

    std::atomic<int> drained{0};
    std::vector<std::future<void>> pending;
    for (int i = 0; i < 100; ++i) pending.push_back(pool.submit([&drained] { drained.fetch_add(1); }));
    pool.shutdown();
    for (auto& future : pending) future.get();
    require(drained.load() == 100, "shutdown drains queued tasks before joining");
    bool rejected = false;
    try { (void)pool.submit([] {}); }
    catch (const std::runtime_error&) { rejected = true; }
    require(rejected, "stopped pool rejects new tasks");
}

void test_database_synchronization() {
    flashdb::storage::Database database;
    constexpr int thread_count = 12;
    constexpr int operations_per_thread = 500;
    std::vector<std::thread> threads;
    threads.reserve(thread_count);
    for (int thread = 0; thread < thread_count; ++thread) {
        threads.emplace_back([thread, &database] {
            for (int i = 0; i < operations_per_thread; ++i) {
                (void)database.increment("shared-counter", 1);
                const auto field = "field-" + std::to_string(thread) + "-" + std::to_string(i);
                (void)database.hash_set("shared-hash", {{field, "value"}});
                (void)database.sorted_set_add("shared-zset", {{static_cast<double>((thread + i) % 17), field}});
                require(database.get("shared-counter").has_value(), "concurrent GET sees a valid string");
            }
        });
    }
    for (auto& thread : threads) thread.join();

    const auto counter = database.get("shared-counter");
    require(counter.has_value() && *counter == std::to_string(thread_count * operations_per_thread),
            "concurrent increments are serialized without lost updates");
    require(database.hash_get_all("shared-hash").size() == thread_count * operations_per_thread,
            "concurrent hash writes preserve every field");
    require(database.sorted_set_range("shared-zset", 0, -1).size() == thread_count * operations_per_thread,
            "concurrent sorted-set writes preserve every member");
    const auto info = database.info();
    require(info.keys == 3 && info.string_keys == 1 && info.hash_keys == 1 && info.sorted_set_keys == 1,
            "concurrent database type counts are consistent");
}
}

int main() {
    test_thread_pool();
    test_database_synchronization();
    std::cout << "Concurrency tests passed\n";
}
