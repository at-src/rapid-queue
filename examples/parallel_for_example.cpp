#include <atomic>
#include <iostream>

#include "rapidqueue/parallel_for.hpp"
#include "rapidqueue/task_executor.hpp"

int main() {
    rapidqueue::task_executor ex(4, 128);
    ex.start();

    std::atomic<long long> sum {0};
    rapidqueue::parallel_for<int>(ex, 0, 100, 10, [&sum](int i) {
        sum.fetch_add(i, std::memory_order_relaxed);
    });

    ex.stop();
    std::cout << "sum: " << sum.load(std::memory_order_relaxed) << "\n";
    return 0;
}
