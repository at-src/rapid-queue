#include <chrono>
#include <iostream>
#include <stdexcept>
#include <thread>

#include "rapidqueue/guarded_executor.hpp"

int main() {
    rapidqueue::guarded_executor ex(2, 64, 2, std::chrono::milliseconds(50));
    ex.start();

    try {
        auto f1 = ex.submit([]() -> int { throw std::runtime_error("fail"); });
        f1.get();
    } catch (const std::exception&) {
        std::cout << "first failure\n";
    }

    try {
        auto f2 = ex.submit([]() -> int { throw std::runtime_error("fail"); });
        f2.get();
    } catch (const std::exception&) {
        std::cout << "second failure\n";
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    auto ok = ex.submit([]() { return 42; });
    std::cout << "result: " << ok.get() << "\n";

    ex.stop();
    return 0;
}
