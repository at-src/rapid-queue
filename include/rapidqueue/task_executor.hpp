#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "rapidqueue/blocking_queue.hpp"
#include "rapidqueue/mpmc_ring_queue.hpp"

namespace rapidqueue {

class task_executor {
public:
    using task_type = std::function<void()>;

    explicit task_executor(
        std::size_t worker_count = default_worker_count(),
        std::size_t queue_capacity = 1024)
        : worker_count_(worker_count == 0 ? 1 : worker_count),
          queue_(std::in_place, queue_capacity) {}

    ~task_executor() {
        stop();
    }

    task_executor(const task_executor&) = delete;
    task_executor& operator=(const task_executor&) = delete;
    task_executor(task_executor&&) = delete;
    task_executor& operator=(task_executor&&) = delete;

    void start() {
        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return;
        }

        workers_.reserve(worker_count_);
        for (std::size_t i = 0; i < worker_count_; ++i) {
            workers_.emplace_back([this]() { worker_loop(); });
        }
    }

    void stop() {
        bool expected = true;
        if (!running_.compare_exchange_strong(expected, false, std::memory_order_acq_rel)) {
            return;
        }

        queue_.close();
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
        workers_.clear();
    }

    bool is_running() const noexcept {
        return running_.load(std::memory_order_acquire);
    }

    std::size_t worker_count() const noexcept {
        return worker_count_;
    }

    template <typename Fn>
    auto submit(Fn&& fn) -> std::future<std::invoke_result_t<Fn&>> {
        using result_type = std::invoke_result_t<Fn&>;
        if (!is_running()) {
            throw std::runtime_error("executor not running");
        }

        auto task = std::make_shared<std::packaged_task<result_type()>>(std::forward<Fn>(fn));
        auto future = task->get_future();
        task_type wrapper = [task]() mutable {
            (*task)();
        };

        for (;;) {
            const auto rc = queue_.push_for(std::move(wrapper), std::chrono::milliseconds(2));
            if (rc == queue_errc::ok) {
                break;
            }
            if (rc == queue_errc::closed || !is_running()) {
                throw std::runtime_error("executor stopped");
            }
        }

        return future;
    }

private:
    static std::size_t default_worker_count() {
        const auto count = std::thread::hardware_concurrency();
        return count == 0 ? 4 : static_cast<std::size_t>(count);
    }

    void worker_loop() {
        while (true) {
            task_type task;
            const auto rc = queue_.pop_for(task, std::chrono::milliseconds(5));
            if (rc == queue_errc::ok) {
                task();
                continue;
            }
            if (rc == queue_errc::closed) {
                break;
            }
            if (!is_running()) {
                continue;
            }
        }
    }

    std::size_t worker_count_;
    blocking_queue<mpmc_ring_queue<task_type>> queue_;
    std::vector<std::thread> workers_;
    std::atomic<bool> running_ {false};
};

} // namespace rapidqueue
