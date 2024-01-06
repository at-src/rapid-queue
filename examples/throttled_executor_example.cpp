#include <iostream>

#include "rapidqueue/throttled_executor.hpp"

int main() {
    rapidqueue::throttled_executor ex(2, 64, 20.0, 2.0);
    ex.start();

    auto a = ex.submit_limited([]() { return 5; }, 1.0);
    auto b = ex.submit_limited([]() { return 7; }, 1.0);

    std::cout << "sum: " << (a.get() + b.get()) << "\n";
    ex.stop();
    return 0;
}
