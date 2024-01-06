#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "rapidqueue/batch_processor.hpp"

namespace {

bool wait_for_count(std::atomic<int>& value, int expected, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (value.load(std::memory_order_acquire) >= expected) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    return value.load(std::memory_order_acquire) >= expected;
}

} // namespace

TEST(batch_processor_tests, flushes_on_batch_size) {
    std::atomic<int> seen {0};

    rapidqueue::batch_processor<int> p(
        4,
        std::chrono::milliseconds(300),
        [&seen](std::vector<int> batch) {
            seen.fetch_add(static_cast<int>(batch.size()), std::memory_order_release);
        },
        2,
        128
    );

    p.start();
    EXPECT_EQ(p.submit(1), rapidqueue::queue_errc::ok);
    EXPECT_EQ(p.submit(2), rapidqueue::queue_errc::ok);
    EXPECT_EQ(p.submit(3), rapidqueue::queue_errc::ok);
    EXPECT_EQ(p.submit(4), rapidqueue::queue_errc::ok);

    EXPECT_TRUE(wait_for_count(seen, 4, std::chrono::milliseconds(300)));
    p.stop();
}

TEST(batch_processor_tests, flushes_on_timer) {
    std::atomic<int> seen {0};

    rapidqueue::batch_processor<int> p(
        8,
        std::chrono::milliseconds(30),
        [&seen](std::vector<int> batch) {
            seen.fetch_add(static_cast<int>(batch.size()), std::memory_order_release);
        },
        2,
        128
    );

    p.start();
    EXPECT_EQ(p.submit(1), rapidqueue::queue_errc::ok);
    EXPECT_EQ(p.submit(2), rapidqueue::queue_errc::ok);
    EXPECT_EQ(p.submit(3), rapidqueue::queue_errc::ok);

    EXPECT_TRUE(wait_for_count(seen, 3, std::chrono::milliseconds(300)));
    p.stop();
}

TEST(batch_processor_tests, stop_flushes_pending_items) {
    std::atomic<int> seen {0};

    rapidqueue::batch_processor<int> p(
        10,
        std::chrono::milliseconds(200),
        [&seen](std::vector<int> batch) {
            seen.fetch_add(static_cast<int>(batch.size()), std::memory_order_release);
        },
        2,
        128
    );

    p.start();
    EXPECT_EQ(p.submit(1), rapidqueue::queue_errc::ok);
    EXPECT_EQ(p.submit(2), rapidqueue::queue_errc::ok);
    EXPECT_EQ(p.submit(3), rapidqueue::queue_errc::ok);
    p.stop();

    EXPECT_EQ(seen.load(std::memory_order_acquire), 3);
}

TEST(batch_processor_tests, rejects_submit_after_stop) {
    rapidqueue::batch_processor<int> p(
        4,
        std::chrono::milliseconds(50),
        [](std::vector<int>) {},
        2,
        64
    );

    p.start();
    p.stop();
    EXPECT_EQ(p.submit(1), rapidqueue::queue_errc::closed);
}

TEST(batch_processor_tests, handles_many_items) {
    std::atomic<int> seen {0};

    rapidqueue::batch_processor<int> p(
        16,
        std::chrono::milliseconds(20),
        [&seen](std::vector<int> batch) {
            seen.fetch_add(static_cast<int>(batch.size()), std::memory_order_release);
        },
        4,
        256
    );

    p.start();
    for (int i = 0; i < 200; ++i) {
        EXPECT_EQ(p.submit(i), rapidqueue::queue_errc::ok);
    }

    EXPECT_TRUE(wait_for_count(seen, 200, std::chrono::milliseconds(500)));
    p.stop();
}
