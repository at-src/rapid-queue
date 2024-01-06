#pragma once

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <mutex>
#include <thread>

namespace rapidqueue {

class token_bucket_limiter {
public:
    token_bucket_limiter(double tokens_per_second, double burst)
        : rate_(tokens_per_second > 0.0 ? tokens_per_second : 1.0),
          burst_(burst > 0.0 ? burst : 1.0),
          tokens_(burst_),
          last_refill_(clock_type::now()) {}

    bool try_acquire(double tokens = 1.0) {
        std::lock_guard<std::mutex> lock(mu_);
        refill_locked();
        if (tokens_ < tokens) {
            return false;
        }
        tokens_ -= tokens;
        return true;
    }

    template <typename Rep, typename Period>
    bool wait_acquire(double tokens, const std::chrono::duration<Rep, Period>& timeout) {
        const auto deadline = clock_type::now() + timeout;
        while (clock_type::now() < deadline) {
            if (try_acquire(tokens)) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return try_acquire(tokens);
    }

    double tokens_approx() const {
        std::lock_guard<std::mutex> lock(mu_);
        return tokens_;
    }

private:
    using clock_type = std::chrono::steady_clock;

    void refill_locked() {
        const auto now = clock_type::now();
        const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(now - last_refill_).count();
        if (elapsed <= 0) {
            return;
        }

        const double add = (static_cast<double>(elapsed) / 1000000.0) * rate_;
        tokens_ = std::min(burst_, tokens_ + add);
        last_refill_ = now;
    }

    double rate_;
    double burst_;

    mutable std::mutex mu_;
    double tokens_;
    clock_type::time_point last_refill_;
};

} // namespace rapidqueue
