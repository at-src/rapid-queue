#include <atomic>
#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "rapidqueue/scheduled_executor.hpp"

TEST(scheduled_executor_tests, runs_immediate_submit) {
    rapidqueue::scheduled_executor ex(2, 128);
    ex.start();

    auto future = ex.submit([]() { return 21 * 2; });
    EXPECT_EQ(future.get(), 42);

    ex.stop();
}

TEST(scheduled_executor_tests, runs_scheduled_task) {
    rapidqueue::scheduled_executor ex(2, 128);
    ex.start();

    const auto start = std::chrono::steady_clock::now();
    auto scheduled = ex.schedule_after(std::chrono::milliseconds(40), []() { return 9; });
    EXPECT_EQ(scheduled.first.get(), 9);

    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start
    );
    EXPECT_GE(elapsed.count(), 20);

    ex.stop();
}

TEST(scheduled_executor_tests, cancel_prevents_execution) {
    rapidqueue::scheduled_executor ex(2, 128);
    ex.start();

    std::atomic<int> hits {0};
    auto scheduled = ex.schedule_after(std::chrono::milliseconds(120), [&hits]() {
        hits.fetch_add(1, std::memory_order_relaxed);
        return 1;
    });
    EXPECT_TRUE(scheduled.second.cancel());

    std::this_thread::sleep_for(std::chrono::milliseconds(180));
    EXPECT_EQ(hits.load(std::memory_order_relaxed), 0);

    ex.stop();
}

TEST(scheduled_executor_tests, supports_many_scheduled_tasks) {
    rapidqueue::scheduled_executor ex(4, 512);
    ex.start();

    std::vector<std::future<int>> futures;
    futures.reserve(40);
    for (int i = 0; i < 40; ++i) {
        futures.push_back(
            ex.schedule_after(std::chrono::milliseconds(5 + (i % 7)), [i]() { return i * i; }).first
        );
    }

    int total = 0;
    for (auto& f : futures) {
        total += f.get();
    }

    ex.stop();
    EXPECT_GT(total, 0);
}

TEST(scheduled_executor_tests, throws_when_not_running) {
    rapidqueue::scheduled_executor ex(2, 64);
    EXPECT_THROW(
        {
            auto scheduled = ex.schedule_after(std::chrono::milliseconds(10), []() { return 1; });
            (void)scheduled;
        },
        std::runtime_error
    );
}
