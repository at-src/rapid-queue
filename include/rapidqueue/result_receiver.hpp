#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <utility>

namespace rapidqueue {

template <typename T>
class result_receiver {
public:
    result_receiver() = default;

    void set_value(const T& value) {
        std::lock_guard<std::mutex> lock(mu_);
        value_.emplace(value);
        ready_ = true;
        cv_.notify_all();
    }

    void set_value(T&& value) {
        std::lock_guard<std::mutex> lock(mu_);
        value_.emplace(std::move(value));
        ready_ = true;
        cv_.notify_all();
    }

    bool try_take(T& out) {
        std::lock_guard<std::mutex> lock(mu_);
        if (!ready_ || !value_.has_value()) {
            return false;
        }
        out = std::move(*value_);
        value_.reset();
        ready_ = false;
        return true;
    }

    T wait() {
        std::unique_lock<std::mutex> lock(mu_);
        cv_.wait(lock, [this]() { return ready_ && value_.has_value(); });
        T out = std::move(*value_);
        value_.reset();
        ready_ = false;
        return out;
    }

    template <typename Rep, typename Period>
    bool wait_for(T& out, const std::chrono::duration<Rep, Period>& timeout) {
        std::unique_lock<std::mutex> lock(mu_);
        if (!cv_.wait_for(lock, timeout, [this]() { return ready_ && value_.has_value(); })) {
            return false;
        }
        out = std::move(*value_);
        value_.reset();
        ready_ = false;
        return true;
    }

private:
    std::mutex mu_;
    std::condition_variable cv_;
    std::optional<T> value_;
    bool ready_ = false;
};

} // namespace rapidqueue
