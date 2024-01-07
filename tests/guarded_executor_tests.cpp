#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>

#include <gtest/gtest.h>

#include "rapidqueue/circuit_breaker.hpp"
#include "rapidqueue/guarded_executor.hpp"

TEST(circuit_breaker_tests, opens_after_threshold_failures) {
    rapidqueue::circuit_breaker b(3, std::chrono::milliseconds(40));
    EXPECT_TRUE(b.allow());
    b.on_failure();
    b.on_failure();
    EXPECT_FALSE(b.is_open());
    b.on_failure();
    EXPECT_TRUE(b.is_open());
}

TEST(circuit_breaker_tests, closes_after_success_in_half_open) {
    rapidqueue::circuit_breaker b(1, std::chrono::milliseconds(20));
    b.on_failure();
    EXPECT_TRUE(b.is_open());

    std::this_thread::sleep_for(std::chrono::milliseconds(25));
    EXPECT_TRUE(b.allow());
    b.on_success();
    EXPECT_FALSE(b.is_open());
}

TEST(guarded_executor_tests, opens_circuit_on_repeated_failures) {
    rapidqueue::guarded_executor ex(2, 64, 2, std::chrono::milliseconds(60));
    ex.start();

    auto f1 = ex.submit([]() -> int { throw std::runtime_error("x"); });
    EXPECT_THROW(f1.get(), std::runtime_error);

    auto f2 = ex.submit([]() -> int { throw std::runtime_error("x"); });
    EXPECT_THROW(f2.get(), std::runtime_error);
    EXPECT_TRUE(ex.is_open());

    EXPECT_THROW(
        {
            auto blocked = ex.submit([]() { return 1; });
            (void)blocked;
        },
        std::runtime_error
    );

    ex.stop();
}

TEST(guarded_executor_tests, allows_after_reset_window) {
    rapidqueue::guarded_executor ex(2, 64, 1, std::chrono::milliseconds(30));
    ex.start();

    auto fail = ex.submit([]() -> int { throw std::runtime_error("x"); });
    EXPECT_THROW(fail.get(), std::runtime_error);
    EXPECT_TRUE(ex.is_open());

    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    auto ok = ex.submit([]() { return 7; });
    EXPECT_EQ(ok.get(), 7);

    ex.stop();
}

TEST(guarded_executor_tests, successful_tasks_keep_circuit_closed) {
    rapidqueue::guarded_executor ex(2, 128, 2, std::chrono::milliseconds(40));
    ex.start();

    auto a = ex.submit([]() { return 1; });
    auto b = ex.submit([]() { return 2; });
    auto c = ex.submit([]() { return 3; });

    EXPECT_EQ(a.get() + b.get() + c.get(), 6);
    EXPECT_FALSE(ex.is_open());
    ex.stop();
}
