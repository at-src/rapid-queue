#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <mutex>

namespace rapidqueue {

class circuit_breaker {
public:
    circuit_breaker(std::size_t failure_threshold, std::chrono::milliseconds reset_timeout)
        : failure_threshold_(failure_threshold == 0 ? 1 : failure_threshold),
          reset_timeout_(reset_timeout) {}

    bool allow() {
        std::lock_guard<std::mutex> lock(mu_);
        if (state_ == state::closed) {
            return true;
        }

        if (state_ == state::open) {
            const auto now = clock_type::now();
            if (now - opened_at_ < reset_timeout_) {
                return false;
            }
            state_ = state::half_open;
            return true;
        }

        return state_ == state::half_open;
    }

    void on_success() {
        std::lock_guard<std::mutex> lock(mu_);
        failure_count_ = 0;
        state_ = state::closed;
    }

    void on_failure() {
        std::lock_guard<std::mutex> lock(mu_);
        ++failure_count_;
        if (failure_count_ >= failure_threshold_) {
            state_ = state::open;
            opened_at_ = clock_type::now();
        }
    }

    bool is_open() const {
        std::lock_guard<std::mutex> lock(mu_);
        return state_ == state::open;
    }

private:
    using clock_type = std::chrono::steady_clock;

    enum class state {
        closed,
        open,
        half_open
    };

    std::size_t failure_threshold_;
    std::chrono::milliseconds reset_timeout_;

    mutable std::mutex mu_;
    std::size_t failure_count_ = 0;
    state state_ = state::closed;
    clock_type::time_point opened_at_ {};
};

} // namespace rapidqueue
