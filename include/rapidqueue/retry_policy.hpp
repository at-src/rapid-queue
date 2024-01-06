#pragma once

#include <chrono>
#include <cstddef>

namespace rapidqueue {

struct retry_policy {
    std::size_t max_attempts = 3;
    std::chrono::milliseconds initial_backoff {2};
    std::chrono::milliseconds max_backoff {100};
    double backoff_multiplier = 2.0;
};

} // namespace rapidqueue
