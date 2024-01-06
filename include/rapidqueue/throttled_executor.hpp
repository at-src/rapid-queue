#pragma once

#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>

#include "rapidqueue/rate_limiter.hpp"
#include "rapidqueue/task_executor.hpp"

namespace rapidqueue {

class throttled_executor {
public:
    throttled_executor(
        std::size_t worker_count,
        std::size_t queue_capacity,
        double tokens_per_second,
        double burst_tokens)
        : executor_(worker_count, queue_capacity),
          limiter_(tokens_per_second, burst_tokens) {}

    void start() {
        executor_.start();
    }

    void stop() {
        executor_.stop();
    }

    bool is_running() const noexcept {
        return executor_.is_running();
    }

    template <typename Fn, typename Rep, typename Period>
    auto submit_limited(
        Fn&& fn,
        double cost_tokens,
        const std::chrono::duration<Rep, Period>& timeout)
        -> std::future<std::invoke_result_t<Fn&>> {
        if (!executor_.is_running()) {
            throw std::runtime_error("executor not running");
        }
        if (!limiter_.wait_acquire(cost_tokens, timeout)) {
            throw std::runtime_error("rate limit timeout");
        }
        return executor_.submit(std::forward<Fn>(fn));
    }

    template <typename Fn>
    auto submit_limited(Fn&& fn, double cost_tokens = 1.0)
        -> std::future<std::invoke_result_t<Fn&>> {
        return submit_limited(std::forward<Fn>(fn), cost_tokens, std::chrono::milliseconds(100));
    }

private:
    task_executor executor_;
    token_bucket_limiter limiter_;
};

} // namespace rapidqueue
