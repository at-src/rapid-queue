#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <utility>

#include "rapidqueue/core_types.hpp"

namespace rapidqueue {

template <typename Queue>
class blocking_queue {
public:
    template <typename... Args>
    explicit blocking_queue(std::in_place_t, Args&&... args)
        : queue_(std::forward<Args>(args)...) {}

    queue_errc push(const typename Queue::value_type& value) {
        std::unique_lock<std::mutex> lock(mu_);
        while (!closed_) {
            const auto rc = queue_.try_push(value);
            if (rc == queue_errc::ok) {
                cv_not_empty_.notify_one();
                return queue_errc::ok;
            }
            cv_not_full_.wait(lock);
        }
        return queue_errc::closed;
    }

    queue_errc push(typename Queue::value_type&& value) {
        std::unique_lock<std::mutex> lock(mu_);
        while (!closed_) {
            const auto rc = queue_.try_push(std::move(value));
            if (rc == queue_errc::ok) {
                cv_not_empty_.notify_one();
                return queue_errc::ok;
            }
            cv_not_full_.wait(lock);
        }
        return queue_errc::closed;
    }

    template <typename Rep, typename Period>
    queue_errc push_for(const typename Queue::value_type& value, const std::chrono::duration<Rep, Period>& timeout) {
        std::unique_lock<std::mutex> lock(mu_);
        auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!closed_) {
            const auto rc = queue_.try_push(value);
            if (rc == queue_errc::ok) {
                cv_not_empty_.notify_one();
                return queue_errc::ok;
            }
            if (cv_not_full_.wait_until(lock, deadline) == std::cv_status::timeout) {
                return queue_errc::full;
            }
        }
        return queue_errc::closed;
    }

    template <typename Rep, typename Period>
    queue_errc push_for(typename Queue::value_type&& value, const std::chrono::duration<Rep, Period>& timeout) {
        std::unique_lock<std::mutex> lock(mu_);
        auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!closed_) {
            const auto rc = queue_.try_push(std::move(value));
            if (rc == queue_errc::ok) {
                cv_not_empty_.notify_one();
                return queue_errc::ok;
            }
            if (cv_not_full_.wait_until(lock, deadline) == std::cv_status::timeout) {
                return queue_errc::full;
            }
        }
        return queue_errc::closed;
    }

    queue_errc pop(typename Queue::value_type& out) {
        std::unique_lock<std::mutex> lock(mu_);
        while (true) {
            const auto rc = queue_.try_pop(out);
            if (rc == queue_errc::ok) {
                cv_not_full_.notify_one();
                return queue_errc::ok;
            }
            if (closed_) {
                return queue_errc::closed;
            }
            cv_not_empty_.wait(lock);
        }
    }

    template <typename Rep, typename Period>
    queue_errc pop_for(typename Queue::value_type& out, const std::chrono::duration<Rep, Period>& timeout) {
        std::unique_lock<std::mutex> lock(mu_);
        auto deadline = std::chrono::steady_clock::now() + timeout;
        while (true) {
            const auto rc = queue_.try_pop(out);
            if (rc == queue_errc::ok) {
                cv_not_full_.notify_one();
                return queue_errc::ok;
            }
            if (closed_) {
                return queue_errc::closed;
            }
            if (cv_not_empty_.wait_until(lock, deadline) == std::cv_status::timeout) {
                return queue_errc::empty;
            }
        }
    }

    void close() {
        std::lock_guard<std::mutex> lock(mu_);
        closed_ = true;
        cv_not_empty_.notify_all();
        cv_not_full_.notify_all();
    }

    bool is_closed() const {
        std::lock_guard<std::mutex> lock(mu_);
        return closed_;
    }

private:
    Queue queue_;
    mutable std::mutex mu_;
    std::condition_variable cv_not_empty_;
    std::condition_variable cv_not_full_;
    bool closed_ = false;
};

} // namespace rapidqueue
