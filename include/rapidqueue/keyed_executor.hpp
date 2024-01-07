#pragma once

#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "rapidqueue/task_executor.hpp"

namespace rapidqueue {

template <typename Key, typename Hash = std::hash<Key>>
class keyed_executor {
public:
    keyed_executor(
        std::size_t shard_count,
        std::size_t workers_per_shard = 1,
        std::size_t queue_capacity = 1024,
        Hash hash = Hash {})
        : shard_count_(shard_count == 0 ? 1 : shard_count),
          workers_per_shard_(workers_per_shard == 0 ? 1 : workers_per_shard),
          hash_(std::move(hash)) {
        shards_.reserve(shard_count_);
        for (std::size_t i = 0; i < shard_count_; ++i) {
            shards_.emplace_back(std::make_unique<task_executor>(workers_per_shard_, queue_capacity));
        }
    }

    void start() {
        for (auto& shard : shards_) {
            shard->start();
        }
    }

    void stop() {
        for (auto& shard : shards_) {
            shard->stop();
        }
    }

    bool is_running() const noexcept {
        if (shards_.empty()) {
            return false;
        }
        return shards_.front()->is_running();
    }

    std::size_t shard_count() const noexcept {
        return shard_count_;
    }

    template <typename Fn>
    auto submit(const Key& key, Fn&& fn) -> std::future<std::invoke_result_t<Fn&>> {
        return shard_for(key).submit(std::forward<Fn>(fn));
    }

private:
    task_executor& shard_for(const Key& key) {
        const std::size_t idx = hash_(key) % shard_count_;
        return *shards_[idx];
    }

    std::size_t shard_count_;
    std::size_t workers_per_shard_;
    Hash hash_;
    std::vector<std::unique_ptr<task_executor>> shards_;
};

} // namespace rapidqueue
