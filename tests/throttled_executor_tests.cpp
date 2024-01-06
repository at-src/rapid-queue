#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>

#include <gtest/gtest.h>

#include "rapidqueue/rate_limiter.hpp"
#include "rapidqueue/throttled_executor.hpp"

TEST(rate_limiter_tests, burst_allows_initial_acquire) {
    rapidqueue::token_bucket_limiter limiter(50.0, 3.0);
    EXPECT_TRUE(limiter.try_acquire());
    EXPECT_TRUE(limiter.try_acquire());
    EXPECT_TRUE(limiter.try_acquire());
    EXPECT_FALSE(limiter.try_acquire());
}

TEST(rate_limiter_tests, refills_over_time) {
    rapidqueue::token_bucket_limiter limiter(20.0, 1.0);
    EXPECT_TRUE(limiter.try_acquire());
    EXPECT_FALSE(limiter.try_acquire());

    std::this_thread::sleep_for(std::chrono::milliseconds(70));
    EXPECT_TRUE(limiter.try_acquire());
}

TEST(throttled_executor_tests, runs_task_with_available_tokens) {
    rapidqueue::throttled_executor ex(2, 64, 100.0, 4.0);
    ex.start();

    auto f = ex.submit_limited([]() { return 9; }, 1.0);
    EXPECT_EQ(f.get(), 9);

    ex.stop();
}

TEST(throttled_executor_tests, throws_when_timeout_on_limit) {
    rapidqueue::throttled_executor ex(2, 64, 1.0, 1.0);
    ex.start();

    auto a = ex.submit_limited([]() { return 1; }, 1.0);
    EXPECT_EQ(a.get(), 1);

    EXPECT_THROW(
        {
            auto b = ex.submit_limited([]() { return 2; }, 1.0, std::chrono::milliseconds(5));
            (void)b;
        },
        std::runtime_error
    );

    ex.stop();
}

TEST(throttled_executor_tests, accepts_after_refill) {
    rapidqueue::throttled_executor ex(2, 64, 10.0, 1.0);
    ex.start();

    auto a = ex.submit_limited([]() { return 3; }, 1.0);
    EXPECT_EQ(a.get(), 3);

    std::this_thread::sleep_for(std::chrono::milliseconds(130));
    auto b = ex.submit_limited([]() { return 4; }, 1.0);
    EXPECT_EQ(b.get(), 4);

    ex.stop();
}
