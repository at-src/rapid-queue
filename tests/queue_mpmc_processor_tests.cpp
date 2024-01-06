#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "rapidqueue/mpmc_ring_queue.hpp"
#include "rapidqueue/queue_processor.hpp"

TEST(mpmc_ring_queue_tests, multithread_roundtrip) {
    rapidqueue::mpmc_ring_queue<int> q(2048);

    constexpr int producer_count = 4;
    constexpr int consumer_count = 4;
    constexpr int per_producer = 2500;
    constexpr int expected = producer_count * per_producer;

    std::atomic<int> produced {0};
    std::atomic<int> consumed {0};

    std::vector<std::thread> producers;
    std::vector<std::thread> consumers;
    producers.reserve(producer_count);
    consumers.reserve(consumer_count);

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

    for (int c = 0; c < consumer_count; ++c) {
        consumers.emplace_back([&]() {
            int value = 0;
            while (consumed.load(std::memory_order_relaxed) < expected) {
                if (q.try_pop(value) == rapidqueue::queue_errc::ok) {
                    consumed.fetch_add(1, std::memory_order_relaxed);
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (auto& t : producers) {
        t.join();
    }
    for (auto& t : consumers) {
        t.join();
    }

    EXPECT_EQ(produced.load(std::memory_order_relaxed), expected);
    EXPECT_EQ(consumed.load(std::memory_order_relaxed), expected);
}

TEST(queue_processor_tests, processes_tasks_and_returns_results) {
    rapidqueue::queue_processor_config cfg;
    cfg.worker_count = 4;
    cfg.task_capacity = 1024;
    cfg.result_capacity = 1024;

    rapidqueue::queue_processor<int, int> processor(
        cfg,
        [](int v) { return v * v; }
    );

    processor.start();

    constexpr int count = 500;
    for (int i = 0; i < count; ++i) {
        ASSERT_EQ(processor.submit(i), rapidqueue::queue_errc::ok);
    }

    int got = 0;
    int value = 0;
    while (got < count) {
        const auto rc = processor.wait_result_for(value, std::chrono::milliseconds(50));
        if (rc == rapidqueue::queue_errc::ok) {
            ++got;
        }
    }

    processor.stop();
    EXPECT_EQ(got, count);
}

TEST(queue_processor_tests, async_receiver_path) {
    rapidqueue::queue_processor_config cfg;
    cfg.worker_count = 2;
    cfg.task_capacity = 128;
    cfg.result_capacity = 128;

    rapidqueue::queue_processor<int, int> processor(
        cfg,
        [](int v) { return v + 7; }
    );

    processor.start();
    auto rx = processor.submit_async(5);
    ASSERT_TRUE(rx != nullptr);

    int out = 0;
    ASSERT_TRUE(rx->wait_for(out, std::chrono::milliseconds(200)));
    EXPECT_EQ(out, 12);

    processor.stop();
}
