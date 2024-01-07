#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

namespace rapidqueue {

struct executor_stats_snapshot {
    std::uint64_t submitted = 0;
    std::uint64_t completed = 0;
    std::uint64_t failed = 0;
    std::uint64_t total_runtime_ns = 0;

    double avg_runtime_us() const {
        if (completed == 0) {
            return 0.0;
        }
        return static_cast<double>(total_runtime_ns) / static_cast<double>(completed) / 1000.0;
    }
};

class executor_stats {
public:
    void on_submit() {
        submitted_.fetch_add(1, std::memory_order_relaxed);
    }

    void on_complete(std::chrono::nanoseconds elapsed) {
        completed_.fetch_add(1, std::memory_order_relaxed);
        total_runtime_ns_.fetch_add(static_cast<std::uint64_t>(elapsed.count()), std::memory_order_relaxed);
    }

    void on_fail(std::chrono::nanoseconds elapsed) {
        failed_.fetch_add(1, std::memory_order_relaxed);
        total_runtime_ns_.fetch_add(static_cast<std::uint64_t>(elapsed.count()), std::memory_order_relaxed);
    }

    executor_stats_snapshot snapshot() const {
        executor_stats_snapshot out;
        out.submitted = submitted_.load(std::memory_order_relaxed);
        out.completed = completed_.load(std::memory_order_relaxed);
        out.failed = failed_.load(std::memory_order_relaxed);
        out.total_runtime_ns = total_runtime_ns_.load(std::memory_order_relaxed);
        return out;
    }

private:
    std::atomic<std::uint64_t> submitted_ {0};
    std::atomic<std::uint64_t> completed_ {0};
    std::atomic<std::uint64_t> failed_ {0};
    std::atomic<std::uint64_t> total_runtime_ns_ {0};
};

} // namespace rapidqueue
