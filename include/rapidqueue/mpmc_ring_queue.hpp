#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

#include "rapidqueue/core_types.hpp"
#include "rapidqueue/type_traits.hpp"

namespace rapidqueue {

template <typename T>
class mpmc_ring_queue {
    static_assert(is_supported_value_v<T>, "value type must be movable");

    struct cell {
        std::atomic<std::size_t> seq;
        std::optional<T> data;

        explicit cell(std::size_t value) : seq(value) {}

        cell(const cell&) = delete;
        cell& operator=(const cell&) = delete;
        cell(cell&& other) noexcept
            : seq(other.seq.load(std::memory_order_relaxed)),
              data(std::move(other.data)) {}

        cell& operator=(cell&& other) noexcept {
            if (this != &other) {
                seq.store(other.seq.load(std::memory_order_relaxed), std::memory_order_relaxed);
                data = std::move(other.data);
            }
            return *this;
        }
    };

public:
    using value_type = T;

    explicit mpmc_ring_queue(std::size_t capacity)
        : capacity_(normalize_capacity(capacity)),
          mask_(capacity_ - 1),
          cells_(init_cells(capacity_)) {}

    std::size_t capacity() const noexcept { return capacity_; }

    queue_errc try_push(const T& value) {
        std::size_t pos = enqueue_pos_.load(std::memory_order_relaxed);

        for (;;) {
            cell& c = cells_[pos & mask_];
            const std::size_t seq = c.seq.load(std::memory_order_acquire);
            const intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);

            if (diff == 0) {
                if (enqueue_pos_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) {
                    c.data.emplace(value);
                    c.seq.store(pos + 1, std::memory_order_release);
                    return queue_errc::ok;
                }
                continue;
            }

            if (diff < 0) {
                return queue_errc::full;
            }

            pos = enqueue_pos_.load(std::memory_order_relaxed);
        }
    }

    queue_errc try_push(T&& value) {
        std::size_t pos = enqueue_pos_.load(std::memory_order_relaxed);

        for (;;) {
            cell& c = cells_[pos & mask_];
            const std::size_t seq = c.seq.load(std::memory_order_acquire);
            const intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);

            if (diff == 0) {
                if (enqueue_pos_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) {
                    c.data.emplace(std::move(value));
                    c.seq.store(pos + 1, std::memory_order_release);
                    return queue_errc::ok;
                }
                continue;
            }

            if (diff < 0) {
                return queue_errc::full;
            }

            pos = enqueue_pos_.load(std::memory_order_relaxed);
        }
    }

    queue_errc try_pop(T& out) {
        std::size_t pos = dequeue_pos_.load(std::memory_order_relaxed);

        for (;;) {
            cell& c = cells_[pos & mask_];
            const std::size_t seq = c.seq.load(std::memory_order_acquire);
            const intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos + 1);

            if (diff == 0) {
                if (dequeue_pos_.compare_exchange_weak(pos, pos + 1, std::memory_order_relaxed)) {
                    out = std::move(*c.data);
                    c.data.reset();
                    c.seq.store(pos + capacity_, std::memory_order_release);
                    return queue_errc::ok;
                }
                continue;
            }

            if (diff < 0) {
                return queue_errc::empty;
            }

            pos = dequeue_pos_.load(std::memory_order_relaxed);
        }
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
        const auto head = dequeue_pos_.load(std::memory_order_acquire);
        const auto tail = enqueue_pos_.load(std::memory_order_acquire);
        return head == tail;
    }

    bool full_approx() const noexcept {
        const auto head = dequeue_pos_.load(std::memory_order_acquire);
        const auto tail = enqueue_pos_.load(std::memory_order_acquire);
        return (tail - head) >= capacity_;
    }

    std::size_t size_approx() const noexcept {
        const auto head = dequeue_pos_.load(std::memory_order_acquire);
        const auto tail = enqueue_pos_.load(std::memory_order_acquire);
        return tail - head;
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

    static std::vector<cell> init_cells(std::size_t n) {
        std::vector<cell> out;
        out.reserve(n);
        for (std::size_t i = 0; i < n; ++i) {
            out.emplace_back(i);
        }
        return out;
    }

    const std::size_t capacity_;
    const std::size_t mask_;
    std::vector<cell> cells_;

    alignas(k_cacheline_size) std::atomic<std::size_t> enqueue_pos_ {0};
    alignas(k_cacheline_size) std::atomic<std::size_t> dequeue_pos_ {0};
};

} // namespace rapidqueue
