#include <iostream>
#include <vector>

#include "rapidqueue/keyed_executor.hpp"

int main() {
    rapidqueue::keyed_executor<int> ex(4, 1, 128);
    ex.start();

    std::vector<std::future<int>> futures;
    for (int i = 0; i < 8; ++i) {
        futures.push_back(ex.submit(i % 2, [i]() { return i * i; }));
    }

    int total = 0;
    for (auto& f : futures) {
        total += f.get();
    }

    ex.stop();
    std::cout << "total: " << total << "\n";
    return 0;
}
