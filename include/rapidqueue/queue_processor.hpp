#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "rapidqueue/backoff_policy.hpp"
#include "rapidqueue/blocking_queue.hpp"
#include "rapidqueue/mpsc_ring_queue.hpp"
#include "rapidqueue/mpmc_ring_queue.hpp"

namespace rapidqueue {

template <typename Task, typename Result>
class queue_processor {
    static_assert(std::is_move_constructible_v<Task>, "task must be movable");
    static_assert(std::is_move_constructible_v<Result>, "result must be movable");

public:
    using handler_type = std::function<Result(Task)>;

    queue_processor(
        std::size_t task_capacity,
        std::size_t result_capacity,
        std::size_t worker_count,
        handler_type handler)
        : task_queue_(blocking_queue<mpmc_ring_queue<Task>>(mpmc_ring_queue<Task>(task_capacity))),
          result_queue_(result_capacity),
          running_(false),
          handler_(std::move(handler)) {
        workers_.reserve(worker_count);
    }

    ~queue_processor() {
        stop();
    }

    void start() {
        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return;
        }

        for (std::size_t i = 0; i < workers_.capacity(); ++i) {
            workers_.emplace_back([this]() { worker_loop(); });
        }
    }

    void stop() {
        bool expected = true;
        if (!running_.compare_exchange_strong(expected, false, std::memory_order_acq_rel)) {
            return;
        }

        task_queue_.close();
        for (auto& t : workers_) {
            if (t.joinable()) {
                t.join();
            }
        }
        workers_.clear();
    }

    queue_errc submit(const Task& task) {
        return task_queue_.push(task);
    }

    queue_errc submit(Task&& task) {
        return task_queue_.push(std::move(task));
    }

    queue_errc try_get_result(Result& out) {
        return result_queue_.try_pop(out);
    }

    template <typename Rep, typename Period>
    queue_errc wait_result_for(Result& out, const std::chrono::duration<Rep, Period>& timeout) {
        auto deadline = std::chrono::steady_clock::now() + timeout;
        backoff_policy backoff;

        while (std::chrono::steady_clock::now() < deadline) {
            const auto rc = result_queue_.try_pop(out);
            if (rc == queue_errc::ok) {
                return queue_errc::ok;
            }
            backoff.pause();
        }
        return queue_errc::empty;
    }

    bool is_running() const noexcept {
        return running_.load(std::memory_order_acquire);
    }

private:
    void worker_loop() {
        while (running_.load(std::memory_order_acquire)) {
            Task task;
            const auto rc = task_queue_.pop_for(task, std::chrono::milliseconds(5));
            if (rc == queue_errc::closed) {
                return;
            }
            if (rc != queue_errc::ok) {
                continue;
            }

            Result result = handler_(std::move(task));
            backoff_policy backoff;
            while (result_queue_.try_push(std::move(result)) != queue_errc::ok) {
                backoff.pause();
            }
        }
    }

    blocking_queue<mpmc_ring_queue<Task>> task_queue_;
    mpsc_ring_queue<Result> result_queue_;
    std::vector<std::thread> workers_;
    std::atomic<bool> running_;
    handler_type handler_;
};

} // namespace rapidqueue
