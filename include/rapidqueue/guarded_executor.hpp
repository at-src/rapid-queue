#pragma once

#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>

#include "rapidqueue/circuit_breaker.hpp"
#include "rapidqueue/task_executor.hpp"

namespace rapidqueue {

class guarded_executor {
public:
    guarded_executor(
        std::size_t worker_count,
        std::size_t queue_capacity,
        std::size_t failure_threshold,
        std::chrono::milliseconds reset_timeout)
        : executor_(worker_count, queue_capacity),
          breaker_(failure_threshold, reset_timeout) {}

    void start() {
        executor_.start();
    }

    void stop() {
        executor_.stop();
    }

    bool is_running() const noexcept {
        return executor_.is_running();
    }

    bool is_open() const {
        return breaker_.is_open();
    }

    template <typename Fn>
    auto submit(Fn&& fn) -> std::future<std::invoke_result_t<Fn&>> {
        using result_type = std::invoke_result_t<Fn&>;
        if (!breaker_.allow()) {
            throw std::runtime_error("circuit open");
        }

        return executor_.submit([this, call = std::forward<Fn>(fn)]() mutable -> result_type {
            try {
                if constexpr (std::is_void_v<result_type>) {
                    call();
                    breaker_.on_success();
                    return;
                } else {
                    auto out = call();
                    breaker_.on_success();
                    return out;
                }
            } catch (...) {
                breaker_.on_failure();
                throw;
            }
        });
    }

private:
    task_executor executor_;
    circuit_breaker breaker_;
};

} // namespace rapidqueue
