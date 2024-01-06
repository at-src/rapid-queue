#include <atomic>
#include <future>
#include <stdexcept>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "rapidqueue/retry_executor.hpp"

TEST(retry_executor_tests, succeeds_without_retry) {
    rapidqueue::retry_executor ex(2, 128);
    ex.start();

    auto f = ex.submit_with_retry(
        []() { return 11; },
        rapidqueue::retry_policy {}
    );
    EXPECT_EQ(f.get(), 11);

    ex.stop();
}

TEST(retry_executor_tests, retries_then_succeeds) {
    rapidqueue::retry_executor ex(2, 128);
    ex.start();

    std::atomic<int> attempts {0};
    rapidqueue::retry_policy policy;
    policy.max_attempts = 5;
    policy.initial_backoff = std::chrono::milliseconds(1);
    policy.max_backoff = std::chrono::milliseconds(3);
    policy.backoff_multiplier = 1.5;

    auto f = ex.submit_with_retry(
        [&attempts]() {
            const int n = attempts.fetch_add(1, std::memory_order_relaxed);
            if (n < 2) {
                throw std::runtime_error("retry");
            }
            return 77;
        },
        policy
    );

    EXPECT_EQ(f.get(), 77);
    EXPECT_EQ(attempts.load(std::memory_order_relaxed), 3);
    ex.stop();
}

TEST(retry_executor_tests, throws_after_max_attempts) {
    rapidqueue::retry_executor ex(2, 128);
    ex.start();

    rapidqueue::retry_policy policy;
    policy.max_attempts = 3;
    policy.initial_backoff = std::chrono::milliseconds(1);
    policy.max_backoff = std::chrono::milliseconds(2);

    auto f = ex.submit_with_retry(
        []() -> int {
            throw std::runtime_error("fail");
        },
        policy
    );

    EXPECT_THROW(f.get(), std::runtime_error);
    ex.stop();
}

TEST(retry_executor_tests, supports_void_task) {
    rapidqueue::retry_executor ex(2, 128);
    ex.start();

    std::atomic<int> hits {0};
    rapidqueue::retry_policy policy;
    policy.max_attempts = 4;
    policy.initial_backoff = std::chrono::milliseconds(1);
    policy.max_backoff = std::chrono::milliseconds(2);

    auto f = ex.submit_with_retry(
        [&hits]() {
            const int n = hits.fetch_add(1, std::memory_order_relaxed);
            if (n < 1) {
                throw std::runtime_error("once");
            }
        },
        policy
    );

    f.get();
    EXPECT_EQ(hits.load(std::memory_order_relaxed), 2);
    ex.stop();
}

TEST(retry_executor_tests, handles_many_retry_tasks) {
    rapidqueue::retry_executor ex(4, 512);
    ex.start();

    std::vector<std::future<int>> futures;
    futures.reserve(60);
    for (int i = 0; i < 60; ++i) {
        futures.push_back(ex.submit_with_retry(
            [i]() { return i * 2; },
            rapidqueue::retry_policy {}
        ));
    }

    int total = 0;
    for (auto& f : futures) {
        total += f.get();
    }

    ex.stop();
    EXPECT_GT(total, 0);
}
