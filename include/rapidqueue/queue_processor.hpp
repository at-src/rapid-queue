#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <thread>
#include <type_traits>
#include <utility>

#include "rapidqueue/backoff_policy.hpp"
#include "rapidqueue/mpsc_ring_queue.hpp"
#include "rapidqueue/mpmc_ring_queue.hpp"
#include "rapidqueue/queue_processor_config.hpp"
#include "rapidqueue/result_receiver.hpp"
#include "rapidqueue/worker_pool.hpp"

namespace rapidqueue {

template <typename Task, typename Result>
class queue_processor {
    static_assert(std::is_move_constructible_v<Task>, "task must be movable");
    static_assert(std::is_move_constructible_v<Result>, "result must be movable");

    struct task_envelope {
        Task task;
        std::shared_ptr<result_receiver<Result>> receiver;
    };

public:
    using handler_type = std::function<Result(Task)>;

    explicit queue_processor(queue_processor_config cfg, handler_type handler)
        : cfg_(cfg),
          task_queue_(cfg.task_capacity),
          result_queue_(cfg.result_capacity),
          running_(false),
          handler_(std::move(handler)),
          workers_(cfg.worker_count) {}

    ~queue_processor() {
        stop();
    }

    void start() {
        bool expected = false;
        if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return;
        }

        workers_.start([this]() {
            worker_tick();
        });
    }

    void stop() {
        bool expected = true;
        if (!running_.compare_exchange_strong(expected, false, std::memory_order_acq_rel)) {
            return;
        }

        workers_.stop();
    }

    queue_errc submit(const Task& task) {
        task_envelope env { task, nullptr };
        backoff_policy backoff;
        while (running_.load(std::memory_order_acquire)) {
            if (task_queue_.try_push(std::move(env)) == queue_errc::ok) {
                return queue_errc::ok;
            }
            backoff.pause();
        }
        return queue_errc::closed;
    }

    queue_errc submit(Task&& task) {
        task_envelope env { std::move(task), nullptr };
        backoff_policy backoff;
        while (running_.load(std::memory_order_acquire)) {
            if (task_queue_.try_push(std::move(env)) == queue_errc::ok) {
                return queue_errc::ok;
            }
            backoff.pause();
        }
        return queue_errc::closed;
    }

    std::shared_ptr<result_receiver<Result>> submit_async(const Task& task) {
        auto rx = std::make_shared<result_receiver<Result>>();
        task_envelope env { task, rx };
        backoff_policy backoff;
        while (running_.load(std::memory_order_acquire)) {
            if (task_queue_.try_push(std::move(env)) == queue_errc::ok) {
                return rx;
            }
            backoff.pause();
        }
        return nullptr;
    }

    std::shared_ptr<result_receiver<Result>> submit_async(Task&& task) {
        auto rx = std::make_shared<result_receiver<Result>>();
        task_envelope env { std::move(task), rx };
        backoff_policy backoff;
        while (running_.load(std::memory_order_acquire)) {
            if (task_queue_.try_push(std::move(env)) == queue_errc::ok) {
                return rx;
            }
            backoff.pause();
        }
        return nullptr;
    }

    queue_errc try_get_result(Result& out) {
        return result_queue_.try_pop(out);
    }

    template <typename Rep, typename Period>
    queue_errc wait_result_for(Result& out, const std::chrono::duration<Rep, Period>& timeout) {
        auto deadline = std::chrono::steady_clock::now() + timeout;
        backoff_policy backoff;

        while (std::chrono::steady_clock::now() < deadline) {
            const auto rc = result_queue_.try_pop(out);
            if (rc == queue_errc::ok) {
                return queue_errc::ok;
            }
            backoff.pause();
        }
        return queue_errc::empty;
    }

    bool is_running() const noexcept {
        return running_.load(std::memory_order_acquire);
    }

private:
    void worker_tick() {
        task_envelope env { Task{}, nullptr };
        const auto rc = task_queue_.try_pop(env);
        if (rc == queue_errc::empty) {
            std::this_thread::sleep_for(cfg_.worker_poll);
            return;
        }
        if (rc != queue_errc::ok) {
            return;
        }

        Result result = handler_(std::move(env.task));
        if (env.receiver) {
            env.receiver->set_value(std::move(result));
            return;
        }

        backoff_policy backoff;
        while (result_queue_.try_push(std::move(result)) != queue_errc::ok) {
            backoff.pause();
        }
    }

    queue_processor_config cfg_;
    mpmc_ring_queue<task_envelope> task_queue_;
    mpsc_ring_queue<Result> result_queue_;
    std::atomic<bool> running_;
    handler_type handler_;
    worker_pool workers_;
};

} // namespace rapidqueue
