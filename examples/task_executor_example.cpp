#include <iostream>
#include <vector>

#include "rapidqueue/task_executor.hpp"

int main() {
    rapidqueue::task_executor executor(4, 128);
    executor.start();

    std::vector<std::future<int>> futures;
    for (int i = 0; i < 16; ++i) {
        futures.push_back(executor.submit([i]() { return i * i; }));
    }

    int total = 0;
    for (auto& f : futures) {
        total += f.get();
    }

    executor.stop();
    std::cout << "sum of squares: " << total << "\n";
    return 0;
}
