#include <thread>

#include <gtest/gtest.h>

#include "rapidqueue/blocking_queue.hpp"
#include "rapidqueue/spsc_ring_queue.hpp"

TEST(blocking_queue_tests, close_unblocks_waiting_pop) {
    rapidqueue::blocking_queue<rapidqueue::spsc_ring_queue<int>> q(
        rapidqueue::spsc_ring_queue<int>(8)
    );

    std::atomic<bool> done {false};
    std::thread t([&]() {
        int out = 0;
        auto rc = q.pop_for(out, std::chrono::milliseconds(100));
        EXPECT_TRUE(rc == rapidqueue::queue_errc::empty || rc == rapidqueue::queue_errc::closed);
        done.store(true, std::memory_order_release);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    q.close();
    t.join();

    EXPECT_TRUE(done.load(std::memory_order_acquire));
}

TEST(blocking_queue_tests, push_pop_for_roundtrip) {
    rapidqueue::blocking_queue<rapidqueue::spsc_ring_queue<int>> q(
        rapidqueue::spsc_ring_queue<int>(8)
    );

    EXPECT_EQ(q.push_for(17, std::chrono::milliseconds(20)), rapidqueue::queue_errc::ok);

    int out = 0;
    EXPECT_EQ(q.pop_for(out, std::chrono::milliseconds(20)), rapidqueue::queue_errc::ok);
    EXPECT_EQ(out, 17);
}
