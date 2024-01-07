#pragma once

#include <chrono>
#include <future>
#include <type_traits>
#include <utility>

#include "rapidqueue/executor_stats.hpp"
#include "rapidqueue/task_executor.hpp"

namespace rapidqueue {

class observed_executor {
public:
    observed_executor(std::size_t worker_count, std::size_t queue_capacity)
        : executor_(worker_count, queue_capacity) {}

    void start() {
        executor_.start();
    }

    void stop() {
        executor_.stop();
    }

    bool is_running() const noexcept {
        return executor_.is_running();
    }

    executor_stats_snapshot stats() const {
        return stats_.snapshot();
    }

    template <typename Fn>
    auto submit(Fn&& fn) -> std::future<std::invoke_result_t<Fn&>> {
        using result_type = std::invoke_result_t<Fn&>;
        stats_.on_submit();

        return executor_.submit([this, call = std::forward<Fn>(fn)]() mutable -> result_type {
            const auto start = clock_type::now();
            try {
                if constexpr (std::is_void_v<result_type>) {
                    call();
                    stats_.on_complete(std::chrono::duration_cast<std::chrono::nanoseconds>(clock_type::now() - start));
                    return;
                } else {
                    auto out = call();
                    stats_.on_complete(std::chrono::duration_cast<std::chrono::nanoseconds>(clock_type::now() - start));
                    return out;
                }
            } catch (...) {
                stats_.on_fail(std::chrono::duration_cast<std::chrono::nanoseconds>(clock_type::now() - start));
                throw;
            }
        });
    }

private:
    using clock_type = std::chrono::steady_clock;

    task_executor executor_;
    executor_stats stats_;
};

} // namespace rapidqueue
