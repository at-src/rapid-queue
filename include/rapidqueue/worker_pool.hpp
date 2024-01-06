#pragma once

#include <atomic>
#include <cstddef>
#include <functional>
#include <thread>
#include <utility>
#include <vector>

namespace rapidqueue {

class worker_pool {
public:
    worker_pool() = default;

    explicit worker_pool(std::size_t worker_count)
        : worker_count_(worker_count) {}

    ~worker_pool() {
        stop();
    }

    worker_pool(const worker_pool&) = delete;
    worker_pool& operator=(const worker_pool&) = delete;

    worker_pool(worker_pool&&) = delete;
    worker_pool& operator=(worker_pool&&) = delete;

    void start(const std::function<void()>& fn) {
        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return;
        }

        threads_.reserve(worker_count_);
        for (std::size_t i = 0; i < worker_count_; ++i) {
            threads_.emplace_back([this, fn]() {
                while (running_.load(std::memory_order_acquire)) {
                    fn();
                }
            });
        }
    }

    void stop() {
        bool expected = true;
        if (!running_.compare_exchange_strong(expected, false, std::memory_order_acq_rel)) {
            return;
        }

        for (auto& t : threads_) {
            if (t.joinable()) {
                t.join();
            }
        }
        threads_.clear();
    }

    bool is_running() const noexcept {
        return running_.load(std::memory_order_acquire);
    }

    std::size_t size() const noexcept {
        return worker_count_;
    }

private:
    std::size_t worker_count_ = 0;
    std::vector<std::thread> threads_;
    std::atomic<bool> running_ {false};
};

} // namespace rapidqueue
