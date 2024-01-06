#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include "rapidqueue/core_types.hpp"
#include "rapidqueue/type_traits.hpp"

namespace rapidqueue {

template <typename T>
class mpsc_ring_queue {
    static_assert(is_supported_value_v<T>, "value type must be movable");

public:
    using value_type = T;

    explicit mpsc_ring_queue(std::size_t capacity)
        : capacity_(normalize_capacity(capacity)),
          mask_(capacity_ - 1),
          slots_(capacity_),
          ready_(capacity_) {
        for (auto& r : ready_) {
            r.store(0, std::memory_order_relaxed);
        }
    }

    std::size_t capacity() const noexcept { return capacity_; }

    queue_errc try_push(const T& value) {
        std::uint64_t tail = tail_.load(std::memory_order_relaxed);
        while (true) {
            const auto head = head_.load(std::memory_order_acquire);
            if ((tail - head) >= capacity_) {
                return queue_errc::full;
            }
            if (tail_.compare_exchange_weak(tail, tail + 1, std::memory_order_acq_rel, std::memory_order_relaxed)) {
                break;
            }
        }

        const auto idx = index_of(tail);
        slots_[idx].emplace(value);
        ready_[idx].store(1, std::memory_order_release);
        return queue_errc::ok;
    }

    queue_errc try_push(T&& value) {
        std::uint64_t tail = tail_.load(std::memory_order_relaxed);
        while (true) {
            const auto head = head_.load(std::memory_order_acquire);
            if ((tail - head) >= capacity_) {
                return queue_errc::full;
            }
            if (tail_.compare_exchange_weak(tail, tail + 1, std::memory_order_acq_rel, std::memory_order_relaxed)) {
                break;
            }
        }

        const auto idx = index_of(tail);
        slots_[idx].emplace(std::move(value));
        ready_[idx].store(1, std::memory_order_release);
        return queue_errc::ok;
    }

    queue_errc try_pop(T& out) {
        const auto head = head_.load(std::memory_order_relaxed);
        const auto tail = tail_.load(std::memory_order_acquire);
        if (head == tail) {
            return queue_errc::empty;
        }

        const auto idx = index_of(head);
        if (ready_[idx].load(std::memory_order_acquire) == 0) {
            return queue_errc::empty;
        }

        out = std::move(*slots_[idx]);
        slots_[idx].reset();
        ready_[idx].store(0, std::memory_order_release);
        head_.store(head + 1, std::memory_order_release);
        return queue_errc::ok;
    }

    template <typename InputIt>
    std::size_t try_push_bulk(InputIt first, InputIt last) {
        std::size_t pushed = 0;
        while (first != last) {
            if (try_push(*first) != queue_errc::ok) {
                break;
            }
            ++first;
            ++pushed;
        }
        return pushed;
    }

    template <typename OutputIt>
    std::size_t try_pop_bulk(OutputIt out, std::size_t max_count) {
        std::size_t popped = 0;
        T value{};
        while (popped < max_count) {
            if (try_pop(value) != queue_errc::ok) {
                break;
            }
            *out++ = std::move(value);
            ++popped;
        }
        return popped;
    }

    bool empty_approx() const noexcept {
        const auto head = head_.load(std::memory_order_acquire);
        const auto tail = tail_.load(std::memory_order_acquire);
        return head == tail;
    }

    bool full_approx() const noexcept {
        const auto head = head_.load(std::memory_order_acquire);
        const auto tail = tail_.load(std::memory_order_acquire);
        return (tail - head) >= capacity_;
    }

    std::size_t size_approx() const noexcept {
        const auto head = head_.load(std::memory_order_acquire);
        const auto tail = tail_.load(std::memory_order_acquire);
        return static_cast<std::size_t>(tail - head);
    }

private:
    static std::size_t normalize_capacity(std::size_t value) {
        if (value < 2) {
            throw std::invalid_argument("capacity must be >= 2");
        }

        std::size_t cap = 1;
        while (cap < value) {
            cap <<= 1;
        }
        return cap;
    }

    std::size_t index_of(std::uint64_t seq) const noexcept {
        return static_cast<std::size_t>(seq) & mask_;
    }

    const std::size_t capacity_;
    const std::size_t mask_;
    std::vector<std::optional<T>> slots_;
    std::vector<std::atomic<std::uint8_t>> ready_;

    alignas(k_cacheline_size) std::atomic<std::uint64_t> head_ {0};
    alignas(k_cacheline_size) std::atomic<std::uint64_t> tail_ {0};
};

} // namespace rapidqueue
