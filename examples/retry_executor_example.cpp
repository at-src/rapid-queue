#include <iostream>
#include <stdexcept>

#include "rapidqueue/retry_executor.hpp"

int main() {
    rapidqueue::retry_executor ex(2, 128);
    ex.start();

    int tries = 0;
    rapidqueue::retry_policy policy;
    policy.max_attempts = 4;

    auto f = ex.submit_with_retry([&tries]() {
        ++tries;
        if (tries < 3) {
            throw std::runtime_error("retry");
        }
        return 42;
    }, policy);

    std::cout << "result: " << f.get() << "\n";
    ex.stop();
    return 0;
}
