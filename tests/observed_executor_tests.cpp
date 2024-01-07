#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "rapidqueue/observed_executor.hpp"

TEST(observed_executor_tests, tracks_submitted_and_completed) {
    rapidqueue::observed_executor ex(4, 256);
    ex.start();

    std::vector<std::future<int>> futures;
    futures.reserve(40);
    for (int i = 0; i < 40; ++i) {
        futures.push_back(ex.submit([i]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            return i * i;
        }));
    }

    int total = 0;
    for (auto& f : futures) {
        total += f.get();
    }
    (void)total;

    ex.stop();
    const auto s = ex.stats();
    EXPECT_EQ(s.submitted, 40u);
    EXPECT_EQ(s.completed, 40u);
    EXPECT_EQ(s.failed, 0u);
    EXPECT_GT(s.total_runtime_ns, 0u);
}

TEST(observed_executor_tests, tracks_failures) {
    rapidqueue::observed_executor ex(2, 64);
    ex.start();

    auto a = ex.submit([]() -> int { throw std::runtime_error("x"); });
    auto b = ex.submit([]() { return 2; });

    EXPECT_THROW(a.get(), std::runtime_error);
    EXPECT_EQ(b.get(), 2);

    ex.stop();
    const auto s = ex.stats();
    EXPECT_EQ(s.submitted, 2u);
    EXPECT_EQ(s.completed, 1u);
    EXPECT_EQ(s.failed, 1u);
}

TEST(observed_executor_tests, supports_void_tasks) {
    rapidqueue::observed_executor ex(2, 64);
    ex.start();

    auto a = ex.submit([]() {});
    auto b = ex.submit([]() {});
    a.get();
    b.get();

    ex.stop();
    const auto s = ex.stats();
    EXPECT_EQ(s.submitted, 2u);
    EXPECT_EQ(s.completed, 2u);
    EXPECT_EQ(s.failed, 0u);
}
