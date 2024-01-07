#include <atomic>
#include <chrono>
#include <future>
#include <thread>
#include <vector>

#include <benchmark/benchmark.h>

#include "rapidqueue/mpsc_ring_queue.hpp"
#include "rapidqueue/mpmc_ring_queue.hpp"
#include "rapidqueue/batch_processor.hpp"
#include "rapidqueue/keyed_executor.hpp"
#include "rapidqueue/observed_executor.hpp"
#include "rapidqueue/spsc_ring_queue.hpp"
#include "rapidqueue/throttled_executor.hpp"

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

static void BM_batch_processor_submit(benchmark::State& state) {
    for (auto _ : state) {
        std::atomic<int> seen {0};
        rapidqueue::batch_processor<int> p(
            16,
            std::chrono::milliseconds(10),
            [&seen](std::vector<int> batch) {
                seen.fetch_add(static_cast<int>(batch.size()), std::memory_order_relaxed);
            },
            2,
            1024
        );

        p.start();
        for (int i = 0; i < 500; ++i) {
            p.submit(i);
        }
        p.stop();
        benchmark::DoNotOptimize(seen.load(std::memory_order_relaxed));
    }
}

static void BM_throttled_executor_submit(benchmark::State& state) {
    for (auto _ : state) {
        rapidqueue::throttled_executor ex(4, 1024, 100000.0, 1000.0);
        ex.start();

        constexpr int count = 256;
        std::vector<std::future<int>> futures;
        futures.reserve(count);
        for (int i = 0; i < count; ++i) {
            futures.push_back(ex.submit_limited([i]() { return i + 1; }, 1.0));
        }

        int total = 0;
        for (auto& f : futures) {
            total += f.get();
        }
        ex.stop();
        benchmark::DoNotOptimize(total);
    }
}

static void BM_keyed_executor_submit(benchmark::State& state) {
    const int shards = static_cast<int>(state.range(0));

    for (auto _ : state) {
        rapidqueue::keyed_executor<int> ex(static_cast<std::size_t>(shards), 1, 1024);
        ex.start();

        constexpr int count = 256;
        std::vector<std::future<int>> futures;
        futures.reserve(count);
        for (int i = 0; i < count; ++i) {
            futures.push_back(ex.submit(i % 64, [i]() { return i + 1; }));
        }

        int total = 0;
        for (auto& f : futures) {
            total += f.get();
        }

        ex.stop();
        benchmark::DoNotOptimize(total);
    }
}

static void BM_observed_executor_submit(benchmark::State& state) {
    for (auto _ : state) {
        rapidqueue::observed_executor ex(4, 1024);
        ex.start();

        constexpr int count = 200;
        std::vector<std::future<void>> futures;
        futures.reserve(count);
        for (int i = 0; i < count; ++i) {
            futures.push_back(ex.submit([]() {}));
        }
        for (auto& f : futures) {
            f.get();
        }

        ex.stop();
        benchmark::DoNotOptimize(ex.stats().completed);
    }
}

BENCHMARK(BM_spsc_roundtrip);
BENCHMARK(BM_mpsc_contended)->Arg(2)->Arg(4)->Arg(8);
BENCHMARK(BM_mpmc_contended)->Args({4, 2})->Args({4, 4})->Args({8, 4});
BENCHMARK(BM_batch_processor_submit);
BENCHMARK(BM_throttled_executor_submit);
BENCHMARK(BM_keyed_executor_submit)->Arg(2)->Arg(4)->Arg(8);
BENCHMARK(BM_observed_executor_submit);

BENCHMARK_MAIN();
