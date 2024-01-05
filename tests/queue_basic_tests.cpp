#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "rapidqueue/mpsc_ring_queue.hpp"
#include "rapidqueue/spsc_ring_queue.hpp"

TEST(spsc_ring_queue_tests, push_pop_roundtrip) {
    rapidqueue::spsc_ring_queue<int> q(8);
    int out = -1;

    EXPECT_EQ(q.try_push(42), rapidqueue::queue_errc::ok);
    EXPECT_EQ(q.try_pop(out), rapidqueue::queue_errc::ok);
    EXPECT_EQ(out, 42);
}

TEST(spsc_ring_queue_tests, full_then_empty) {
    rapidqueue::spsc_ring_queue<int> q(4);
    int out = 0;

    EXPECT_EQ(q.try_push(1), rapidqueue::queue_errc::ok);
    EXPECT_EQ(q.try_push(2), rapidqueue::queue_errc::ok);
    EXPECT_EQ(q.try_push(3), rapidqueue::queue_errc::ok);
    EXPECT_EQ(q.try_push(4), rapidqueue::queue_errc::ok);
    EXPECT_EQ(q.try_push(5), rapidqueue::queue_errc::full);

    EXPECT_EQ(q.try_pop(out), rapidqueue::queue_errc::ok);
    EXPECT_EQ(q.try_pop(out), rapidqueue::queue_errc::ok);
    EXPECT_EQ(q.try_pop(out), rapidqueue::queue_errc::ok);
    EXPECT_EQ(q.try_pop(out), rapidqueue::queue_errc::ok);
    EXPECT_EQ(q.try_pop(out), rapidqueue::queue_errc::empty);
}

TEST(mpsc_ring_queue_tests, multithread_push_and_pop) {
    rapidqueue::mpsc_ring_queue<int> q(1024);

    constexpr int producer_count = 4;
    constexpr int per_producer = 2000;
    constexpr int expected_total = producer_count * per_producer;

    std::atomic<int> produced {0};
    std::atomic<int> consumed {0};

    std::vector<std::thread> producers;
    producers.reserve(producer_count);

    for (int p = 0; p < producer_count; ++p) {
        producers.emplace_back([&]() {
            for (int i = 0; i < per_producer; ++i) {
                while (q.try_push(i) != rapidqueue::queue_errc::ok) {
                    std::this_thread::yield();
                }
                produced.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    std::thread consumer([&]() {
        int value = 0;
        while (consumed.load(std::memory_order_relaxed) < expected_total) {
            if (q.try_pop(value) == rapidqueue::queue_errc::ok) {
                consumed.fetch_add(1, std::memory_order_relaxed);
            } else {
                std::this_thread::yield();
            }
        }
    });

    for (auto& t : producers) {
        t.join();
    }
    consumer.join();

    EXPECT_EQ(produced.load(std::memory_order_relaxed), expected_total);
    EXPECT_EQ(consumed.load(std::memory_order_relaxed), expected_total);
    EXPECT_TRUE(q.empty_approx());
}
