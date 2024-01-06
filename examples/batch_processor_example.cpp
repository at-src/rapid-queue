#include <chrono>
#include <iostream>
#include <vector>

#include "rapidqueue/batch_processor.hpp"

int main() {
    rapidqueue::batch_processor<int> p(
        4,
        std::chrono::milliseconds(25),
        [](std::vector<int> batch) {
            std::cout << "batch size: " << batch.size() << "\n";
        },
        2,
        128
    );

    p.start();
    for (int i = 0; i < 10; ++i) {
        p.submit(i);
    }
    p.stop();
    return 0;
}
