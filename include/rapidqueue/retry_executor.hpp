#pragma once

#include <chrono>
#include <future>
#include <thread>
#include <type_traits>
#include <utility>

#include "rapidqueue/retry_policy.hpp"
#include "rapidqueue/task_executor.hpp"

namespace rapidqueue {

class retry_executor {
public:
    explicit retry_executor(
        std::size_t worker_count = std::thread::hardware_concurrency(),
        std::size_t queue_capacity = 1024)
        : executor_(worker_count == 0 ? 4 : worker_count, queue_capacity) {}

    void start() {
        executor_.start();
    }

    void stop() {
        executor_.stop();
    }

    bool is_running() const noexcept {
        return executor_.is_running();
    }

    template <typename Fn>
    auto submit(Fn&& fn) -> std::future<std::invoke_result_t<Fn&>> {
        return executor_.submit(std::forward<Fn>(fn));
    }

    template <typename Fn>
    auto submit_with_retry(Fn&& fn, retry_policy policy) -> std::future<std::invoke_result_t<Fn&>> {
        using result_type = std::invoke_result_t<Fn&>;
        return executor_.submit([call = std::forward<Fn>(fn), policy]() mutable -> result_type {
            std::size_t attempts = 0;
            auto backoff = policy.initial_backoff;
            if (policy.max_attempts == 0) {
                policy.max_attempts = 1;
            }

            while (true) {
                try {
                    if constexpr (std::is_void_v<result_type>) {
                        call();
                        return;
                    } else {
                        return call();
                    }
                } catch (...) {
                    ++attempts;
                    if (attempts >= policy.max_attempts) {
                        throw;
                    }
                    std::this_thread::sleep_for(backoff);

                    const auto grown = static_cast<long long>(
                        static_cast<double>(backoff.count()) * policy.backoff_multiplier
                    );
                    if (grown <= 0) {
                        backoff = policy.initial_backoff;
                    } else if (grown > policy.max_backoff.count()) {
                        backoff = policy.max_backoff;
                    } else {
                        backoff = std::chrono::milliseconds(grown);
                    }
                }
            }
        });
    }

private:
    task_executor executor_;
};

} // namespace rapidqueue
