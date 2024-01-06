#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

#include "rapidqueue/core_types.hpp"
#include "rapidqueue/task_executor.hpp"

namespace rapidqueue {

template <typename T>
class batch_processor {
public:
    using handler_type = std::function<void(std::vector<T>)>;

    batch_processor(
        std::size_t batch_size,
        std::chrono::milliseconds flush_interval,
        handler_type handler,
        std::size_t worker_count = 2,
        std::size_t queue_capacity = 1024)
        : batch_size_(batch_size == 0 ? 1 : batch_size),
          flush_interval_(flush_interval),
          handler_(std::move(handler)),
          executor_(worker_count, queue_capacity) {}

    ~batch_processor() {
        stop();
    }

    batch_processor(const batch_processor&) = delete;
    batch_processor& operator=(const batch_processor&) = delete;
    batch_processor(batch_processor&&) = delete;
    batch_processor& operator=(batch_processor&&) = delete;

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
        timer_thread_ = std::thread([this]() { timer_loop(); });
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
        if (timer_thread_.joinable()) {
            timer_thread_.join();
        }

        flush();
        executor_.stop();
    }

    bool is_running() const noexcept {
        return running_.load(std::memory_order_acquire);
    }

    queue_errc submit(const T& value) {
        return submit_impl(value);
    }

    queue_errc submit(T&& value) {
        return submit_impl(std::move(value));
    }

    void flush() {
        std::vector<T> batch;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (pending_.empty()) {
                return;
            }
            batch.swap(pending_);
        }
        dispatch(std::move(batch));
    }

private:
    template <typename U>
    queue_errc submit_impl(U&& value) {
        if (!is_running()) {
            return queue_errc::closed;
        }

        std::vector<T> batch;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (stopping_) {
                return queue_errc::closed;
            }
            pending_.emplace_back(std::forward<U>(value));
            if (pending_.size() >= batch_size_) {
                batch.swap(pending_);
            }
        }

        cv_.notify_one();
        if (!batch.empty()) {
            dispatch(std::move(batch));
        }
        return queue_errc::ok;
    }

    void timer_loop() {
        std::unique_lock<std::mutex> lock(mu_);
        while (true) {
            if (stopping_) {
                break;
            }

            cv_.wait_for(lock, flush_interval_);
            if (stopping_) {
                break;
            }
            if (pending_.empty()) {
                continue;
            }

            std::vector<T> batch;
            batch.swap(pending_);
            lock.unlock();
            dispatch(std::move(batch));
            lock.lock();
        }
    }

    void dispatch(std::vector<T> batch) {
        if (batch.empty()) {
            return;
        }
        executor_.submit([this, batch = std::move(batch)]() mutable {
            handler_(std::move(batch));
        });
    }

    std::size_t batch_size_;
    std::chrono::milliseconds flush_interval_;
    handler_type handler_;
    task_executor executor_;

    std::atomic<bool> running_ {false};
    std::thread timer_thread_;
    std::mutex mu_;
    std::condition_variable cv_;
    std::vector<T> pending_;
    bool stopping_ = false;
};

} // namespace rapidqueue
