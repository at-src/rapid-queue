#include <atomic>
#include <thread>
#include <vector>

#include <benchmark/benchmark.h>

#include "rapidqueue/mpsc_ring_queue.hpp"
#include "rapidqueue/mpmc_ring_queue.hpp"
#include "rapidqueue/spsc_ring_queue.hpp"

static void BM_spsc_roundtrip(benchmark::State& state) {
    rapidqueue::spsc_ring_queue<int> q(1 << 14);

    for (auto _ : state) {
        int out = 0;
        while (q.try_push(1) != rapidqueue::queue_errc::ok) {}
        while (q.try_pop(out) != rapidqueue::queue_errc::ok) {}
        benchmark::DoNotOptimize(out);
    }
}

static void BM_mpsc_contended(benchmark::State& state) {
    const int producer_count = static_cast<int>(state.range(0));
    const int iters = 20000;

    for (auto _ : state) {
        rapidqueue::mpsc_ring_queue<int> q(1 << 16);
        std::atomic<int> consumed {0};

        std::vector<std::thread> producers;
        producers.reserve(producer_count);

        for (int p = 0; p < producer_count; ++p) {
            producers.emplace_back([&]() {
                for (int i = 0; i < iters; ++i) {
                    while (q.try_push(i) != rapidqueue::queue_errc::ok) {
                        std::this_thread::yield();
                    }
                }
            });
        }

        std::thread consumer([&]() {
            int value = 0;
            const int target = producer_count * iters;
            while (consumed.load(std::memory_order_relaxed) < target) {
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
    }
}

static void BM_mpmc_contended(benchmark::State& state) {
    const int producer_count = static_cast<int>(state.range(0));
    const int consumer_count = static_cast<int>(state.range(1));
    const int iters = 12000;

    for (auto _ : state) {
        rapidqueue::mpmc_ring_queue<int> q(1 << 16);
        std::atomic<int> consumed {0};

        std::vector<std::thread> producers;
        std::vector<std::thread> consumers;
        producers.reserve(producer_count);
        consumers.reserve(consumer_count);

        for (int p = 0; p < producer_count; ++p) {
            producers.emplace_back([&]() {
                for (int i = 0; i < iters; ++i) {
                    while (q.try_push(i) != rapidqueue::queue_errc::ok) {
                        std::this_thread::yield();
                    }
                }
            });
        }

        for (int c = 0; c < consumer_count; ++c) {
            consumers.emplace_back([&]() {
                int value = 0;
                const int target = producer_count * iters;
                while (consumed.load(std::memory_order_relaxed) < target) {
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
    }
}

BENCHMARK(BM_spsc_roundtrip);
BENCHMARK(BM_mpsc_contended)->Arg(2)->Arg(4)->Arg(8);
BENCHMARK(BM_mpmc_contended)->Args({4, 2})->Args({4, 4})->Args({8, 4});

BENCHMARK_MAIN();
