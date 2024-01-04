#pragma once

#include <cstddef>
#include <cstdint>

namespace rapidqueue {

inline constexpr std::size_t k_cacheline_size = 64;

enum class queue_errc : std::uint8_t {
    ok = 0,
    empty,
    full,
    closed,
    invalid_arg,
};

enum class wait_policy : std::uint8_t {
    no_wait = 0,
    block,
};

struct queue_stats {
    std::uint64_t pushed = 0;
    std::uint64_t popped = 0;
    std::uint64_t push_fail = 0;
    std::uint64_t pop_fail = 0;
};

struct queue_limits {
    std::size_t capacity = 0;
    bool allow_growth = false;
    std::size_t max_capacity = 0;
};

} // namespace rapidqueue