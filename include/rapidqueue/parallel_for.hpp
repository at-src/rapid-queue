#pragma once

#include <algorithm>
#include <cstddef>
#include <future>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

#include "rapidqueue/task_executor.hpp"

namespace rapidqueue {

template <typename Index, typename Fn>
void parallel_for(
    task_executor& executor,
    Index begin,
    Index end,
    std::size_t chunk_size,
    Fn&& fn) {
    static_assert(std::is_integral_v<Index>, "index must be integral");

    if (end <= begin) {
        return;
    }
    if (chunk_size == 0) {
        throw std::invalid_argument("chunk_size must be > 0");
    }

    std::vector<std::future<void>> futures;
    for (Index i = begin; i < end;) {
        const Index chunk_end = static_cast<Index>(
            std::min<std::size_t>(static_cast<std::size_t>(end - i), chunk_size) + i
        );
        futures.push_back(executor.submit([start = i, finish = chunk_end, &fn]() {
            for (Index j = start; j < finish; ++j) {
                fn(j);
            }
        }));
        i = chunk_end;
    }

    for (auto& f : futures) {
        f.get();
    }
}

} // namespace rapidqueue
