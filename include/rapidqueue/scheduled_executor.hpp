#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <future>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "rapidqueue/task_executor.hpp"

namespace rapidqueue {

class scheduled_task_handle {
public:
    scheduled_task_handle() = default;

    explicit scheduled_task_handle(std::shared_ptr<std::atomic<bool>> cancelled)
        : cancelled_(std::move(cancelled)) {}

    bool cancel() {
        if (!cancelled_) {
            return false;
        }
        cancelled_->store(true, std::memory_order_release);
        return true;
    }

    bool valid() const noexcept {
        return static_cast<bool>(cancelled_);
    }

private:
    std::shared_ptr<std::atomic<bool>> cancelled_;
};

class scheduled_executor {
public:
    explicit scheduled_executor(
        std::size_t worker_count = std::thread::hardware_concurrency(),
        std::size_t queue_capacity = 1024)
        : executor_(worker_count == 0 ? 4 : worker_count, queue_capacity) {}

    ~scheduled_executor() {
        stop();
    }

    scheduled_executor(const scheduled_executor&) = delete;
    scheduled_executor& operator=(const scheduled_executor&) = delete;
    scheduled_executor(scheduled_executor&&) = delete;
    scheduled_executor& operator=(scheduled_executor&&) = delete;

    void start() {
        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return;
        }

        {
            std::lock_guard<std::mutex> lock(mu_);
            stopping_ = false;
        }

        executor_.start();
        scheduler_thread_ = std::thread([this]() { scheduler_loop(); });
    }

    void stop() {
        bool expected = true;
        if (!running_.compare_exchange_strong(expected, false, std::memory_order_acq_rel)) {
            return;
        }

        {
            std::lock_guard<std::mutex> lock(mu_);
            stopping_ = true;
        }
        cv_.notify_all();

        if (scheduler_thread_.joinable()) {
            scheduler_thread_.join();
        }
        executor_.stop();
    }

    bool is_running() const noexcept {
        return running_.load(std::memory_order_acquire);
    }

    template <typename Fn>
    auto submit(Fn&& fn) -> std::future<std::invoke_result_t<Fn&>> {
        return executor_.submit(std::forward<Fn>(fn));
    }

    template <typename Rep, typename Period, typename Fn>
    auto schedule_after(const std::chrono::duration<Rep, Period>& delay, Fn&& fn)
        -> std::pair<std::future<std::invoke_result_t<Fn&>>, scheduled_task_handle> {
        using result_type = std::invoke_result_t<Fn&>;
        if (!is_running()) {
            throw std::runtime_error("executor not running");
        }

        auto cancelled = std::make_shared<std::atomic<bool>>(false);
        auto task = std::make_shared<std::packaged_task<result_type()>>(std::forward<Fn>(fn));
        auto future = task->get_future();

        timed_item item;
        item.id = next_id_.fetch_add(1, std::memory_order_relaxed);
        item.when = std::chrono::steady_clock::now() + delay;
        item.cancelled = cancelled;
        item.task = [task]() mutable {
            (*task)();
        };

        {
            std::lock_guard<std::mutex> lock(mu_);
            queue_.push(std::move(item));
        }
        cv_.notify_one();
        return {std::move(future), scheduled_task_handle(cancelled)};
    }

private:
    using clock_type = std::chrono::steady_clock;

    struct timed_item {
        std::uint64_t id = 0;
        clock_type::time_point when {};
        std::shared_ptr<std::atomic<bool>> cancelled;
        std::function<void()> task;
    };

    struct timed_item_compare {
        bool operator()(const timed_item& a, const timed_item& b) const {
            if (a.when == b.when) {
                return a.id > b.id;
            }
            return a.when > b.when;
        }
    };

    void scheduler_loop() {
        std::unique_lock<std::mutex> lock(mu_);
        while (true) {
            if (stopping_ && queue_.empty()) {
                break;
            }

            if (queue_.empty()) {
                cv_.wait(lock, [this]() { return stopping_ || !queue_.empty(); });
                continue;
            }

            auto next = queue_.top();
            const auto now = clock_type::now();
            if (next.when > now) {
                cv_.wait_until(lock, next.when, [this, &next]() {
                    return stopping_ || queue_.empty() || queue_.top().id != next.id;
                });
                continue;
            }

            queue_.pop();
            lock.unlock();
            dispatch(std::move(next));
            lock.lock();
        }
    }

    void dispatch(timed_item item) {
        if (!item.cancelled || item.cancelled->load(std::memory_order_acquire)) {
            return;
        }

        executor_.submit([task = std::move(item.task), cancelled = std::move(item.cancelled)]() mutable {
            if (cancelled->load(std::memory_order_acquire)) {
                return;
            }
            task();
        });
    }

    task_executor executor_;
    std::thread scheduler_thread_;

    std::atomic<bool> running_ {false};
    std::atomic<std::uint64_t> next_id_ {1};

    std::mutex mu_;
    std::condition_variable cv_;
    std::priority_queue<timed_item, std::vector<timed_item>, timed_item_compare> queue_;
    bool stopping_ = false;
};

} // namespace rapidqueue
