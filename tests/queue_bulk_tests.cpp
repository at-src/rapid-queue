#include <array>
#include <cstddef>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "rapidqueue/mpmc_ring_queue.hpp"
#include "rapidqueue/mpsc_ring_queue.hpp"
#include "rapidqueue/spsc_ring_queue.hpp"

TEST(queue_bulk_tests, spsc_bulk_push_pop) {
    rapidqueue::spsc_ring_queue<int> q(8);
    const std::array<int, 6> input {1, 2, 3, 4, 5, 6};

    EXPECT_EQ(q.try_push_bulk(input.begin(), input.end()), input.size());

    std::vector<int> out;
    out.resize(6);
    EXPECT_EQ(q.try_pop_bulk(out.begin(), out.size()), out.size());
    EXPECT_EQ(out, (std::vector<int>{1, 2, 3, 4, 5, 6}));
}

TEST(queue_bulk_tests, spsc_bulk_partial_when_full) {
    rapidqueue::spsc_ring_queue<int> q(4);
    const std::array<int, 6> input {1, 2, 3, 4, 5, 6};

    EXPECT_EQ(q.try_push_bulk(input.begin(), input.end()), 4u);
}

TEST(queue_bulk_tests, mpsc_bulk_push_and_pop) {
    rapidqueue::mpsc_ring_queue<int> q(16);
    const std::array<int, 8> input {10, 11, 12, 13, 14, 15, 16, 17};

    EXPECT_EQ(q.try_push_bulk(input.begin(), input.end()), input.size());

    std::vector<int> out;
    out.resize(8);
    EXPECT_EQ(q.try_pop_bulk(out.begin(), out.size()), out.size());
    EXPECT_EQ(out, (std::vector<int>{10, 11, 12, 13, 14, 15, 16, 17}));
}

TEST(queue_bulk_tests, mpmc_bulk_partial_when_empty) {
    rapidqueue::mpmc_ring_queue<int> q(8);

    EXPECT_EQ(q.try_push(20), rapidqueue::queue_errc::ok);
    EXPECT_EQ(q.try_push(21), rapidqueue::queue_errc::ok);

    std::vector<int> out;
    out.resize(4);
    EXPECT_EQ(q.try_pop_bulk(out.begin(), out.size()), 2u);
    EXPECT_EQ(out[0], 20);
    EXPECT_EQ(out[1], 21);
}

TEST(queue_bulk_tests, mpmc_bulk_multithread_smoke) {
    rapidqueue::mpmc_ring_queue<int> q(256);
    constexpr int producers = 3;
    constexpr int items = 200;

    std::atomic<int> produced {0};
    std::atomic<int> consumed {0};

    std::vector<std::thread> threads;
    threads.reserve(producers);
    for (int p = 0; p < producers; ++p) {
        threads.emplace_back([&]() {
            std::array<int, 8> local {};
            for (int i = 0; i < items; i += 8) {
                for (int j = 0; j < 8; ++j) {
                    local[static_cast<std::size_t>(j)] = i + j;
                }

                std::size_t done = 0;
                while (done < local.size()) {
                    done += q.try_push_bulk(local.begin() + static_cast<std::ptrdiff_t>(done), local.end());
                    if (done < local.size()) {
                        std::this_thread::yield();
                    }
                }
                produced.fetch_add(8, std::memory_order_relaxed);
            }
        });
    }

    std::thread consumer([&]() {
        std::array<int, 16> local {};
        while (consumed.load(std::memory_order_relaxed) < producers * items) {
            const auto n = q.try_pop_bulk(local.begin(), local.size());
            if (n == 0) {
                std::this_thread::yield();
                continue;
            }
            consumed.fetch_add(static_cast<int>(n), std::memory_order_relaxed);
        }
    });

    for (auto& t : threads) {
        t.join();
    }
    consumer.join();

    EXPECT_EQ(produced.load(std::memory_order_relaxed), producers * items);
    EXPECT_EQ(consumed.load(std::memory_order_relaxed), producers * items);
}
