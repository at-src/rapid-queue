#pragma once

#include <cstddef>
#include <chrono>

namespace rapidqueue {

struct queue_processor_config {
    std::size_t worker_count = 1;
    std::size_t task_capacity = 1024;
    std::size_t result_capacity = 1024;
    std::chrono::milliseconds worker_poll = std::chrono::milliseconds(5);
};

} // namespace rapidqueue
