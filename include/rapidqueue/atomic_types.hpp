#pragma once

#include <atomic>
#include <cstddef>

namespace rapidqueue {

struct alignas(64) cacheline_atomic_size_t {
    std::atomic<std::size_t> value {0};
};

} // namespace rapidqueue