#include <atomic>
#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "rapidqueue/task_executor.hpp"

TEST(task_executor_tests, executes_submitted_tasks) {
    rapidqueue::task_executor executor(4, 256);
    executor.start();

    constexpr int count = 200;
    std::vector<std::future<int>> futures;
    futures.reserve(count);
    for (int i = 0; i < count; ++i) {
        futures.push_back(executor.submit([i]() { return i * 3; }));
    }

    int sum = 0;
    for (auto& f : futures) {
        sum += f.get();
    }

    executor.stop();
    EXPECT_EQ(sum, (count - 1) * count / 2 * 3);
}

TEST(task_executor_tests, throws_when_submitting_before_start) {
    rapidqueue::task_executor executor(2, 64);
    EXPECT_THROW(
        {
            auto future = executor.submit([]() { return 1; });
            (void)future;
        },
        std::runtime_error
    );
}

TEST(task_executor_tests, throws_after_stop) {
    rapidqueue::task_executor executor(2, 64);
    executor.start();

    auto future = executor.submit([]() { return 7; });
    EXPECT_EQ(future.get(), 7);

    executor.stop();

    EXPECT_THROW(
        {
            auto next = executor.submit([]() { return 8; });
            (void)next;
        },
        std::runtime_error
    );
}

TEST(task_executor_tests, supports_void_tasks) {
    rapidqueue::task_executor executor(2, 128);
    executor.start();

    std::atomic<int> done {0};
    constexpr int count = 100;
    std::vector<std::future<void>> futures;
    futures.reserve(count);

    for (int i = 0; i < count; ++i) {
        futures.push_back(executor.submit([&done]() { done.fetch_add(1, std::memory_order_relaxed); }));
    }

    for (auto& f : futures) {
        f.get();
    }

    executor.stop();
    EXPECT_EQ(done.load(std::memory_order_relaxed), count);
}
