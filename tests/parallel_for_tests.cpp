#include <atomic>
#include <numeric>
#include <stdexcept>
#include <vector>

#include <gtest/gtest.h>

#include "rapidqueue/parallel_for.hpp"
#include "rapidqueue/task_executor.hpp"

TEST(parallel_for_tests, sums_range_in_parallel) {
    rapidqueue::task_executor ex(4, 256);
    ex.start();

    std::atomic<long long> sum {0};
    rapidqueue::parallel_for<int>(ex, 0, 1000, 64, [&sum](int i) {
        sum.fetch_add(i, std::memory_order_relaxed);
    });

    ex.stop();
    EXPECT_EQ(sum.load(std::memory_order_relaxed), 999LL * 1000LL / 2LL);
}

TEST(parallel_for_tests, no_work_for_empty_range) {
    rapidqueue::task_executor ex(2, 64);
    ex.start();

    std::atomic<int> hits {0};
    rapidqueue::parallel_for<int>(ex, 10, 10, 4, [&hits](int) {
        hits.fetch_add(1, std::memory_order_relaxed);
    });

    ex.stop();
    EXPECT_EQ(hits.load(std::memory_order_relaxed), 0);
}

TEST(parallel_for_tests, throws_on_zero_chunk_size) {
    rapidqueue::task_executor ex(2, 64);
    ex.start();

    EXPECT_THROW(
        {
            rapidqueue::parallel_for<int>(ex, 0, 10, 0, [](int) {});
        },
        std::invalid_argument
    );

    ex.stop();
}

TEST(parallel_for_tests, writes_to_vector) {
    rapidqueue::task_executor ex(4, 128);
    ex.start();

    std::vector<int> out(200, 0);
    rapidqueue::parallel_for<int>(ex, 0, static_cast<int>(out.size()), 17, [&out](int i) {
        out[static_cast<std::size_t>(i)] = i * 3;
    });

    ex.stop();
    for (int i = 0; i < static_cast<int>(out.size()); ++i) {
        EXPECT_EQ(out[static_cast<std::size_t>(i)], i * 3);
    }
}
