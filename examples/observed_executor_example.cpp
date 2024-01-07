#include <iostream>

#include "rapidqueue/observed_executor.hpp"

int main() {
    rapidqueue::observed_executor ex(2, 128);
    ex.start();

    auto a = ex.submit([]() { return 10; });
    auto b = ex.submit([]() { return 20; });
    std::cout << "sum: " << (a.get() + b.get()) << "\n";

    ex.stop();
    const auto s = ex.stats();
    std::cout << "submitted: " << s.submitted << ", completed: " << s.completed << "\n";
    return 0;
}
