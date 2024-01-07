#include <atomic>
#include <chrono>
#include <future>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "rapidqueue/keyed_executor.hpp"

TEST(keyed_executor_tests, executes_tasks_for_different_keys) {
    rapidqueue::keyed_executor<int> ex(4, 1, 128);
    ex.start();

    std::vector<std::future<int>> futures;
    futures.reserve(80);
    for (int i = 0; i < 80; ++i) {
        futures.push_back(ex.submit(i, [i]() { return i * 2; }));
    }

    int sum = 0;
    for (auto& f : futures) {
        sum += f.get();
    }

    ex.stop();
    EXPECT_GT(sum, 0);
}

TEST(keyed_executor_tests, keeps_single_key_order_on_single_worker_shard) {
    rapidqueue::keyed_executor<int> ex(2, 1, 128);
    ex.start();

    std::vector<std::future<int>> futures;
    futures.reserve(20);
    for (int i = 0; i < 20; ++i) {
        futures.push_back(ex.submit(7, [i]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            return i;
        }));
    }

    for (int i = 0; i < 20; ++i) {
        EXPECT_EQ(futures[static_cast<std::size_t>(i)].get(), i);
    }

    ex.stop();
}

TEST(keyed_executor_tests, supports_many_submissions_same_key) {
    rapidqueue::keyed_executor<int> ex(8, 1, 256);
    ex.start();

    std::atomic<int> done {0};
    std::vector<std::future<void>> futures;
    futures.reserve(200);
    for (int i = 0; i < 200; ++i) {
        futures.push_back(ex.submit(42, [&done]() {
            done.fetch_add(1, std::memory_order_relaxed);
        }));
    }

    for (auto& f : futures) {
        f.get();
    }

    ex.stop();
    EXPECT_EQ(done.load(std::memory_order_relaxed), 200);
}

TEST(keyed_executor_tests, shard_count_reports_configured_value) {
    rapidqueue::keyed_executor<int> ex(6, 1, 64);
    EXPECT_EQ(ex.shard_count(), 6u);
}
