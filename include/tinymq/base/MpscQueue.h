#pragma once

#include "tinymq/base/NonCopyable.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <utility>
#include <vector>

namespace tinymq {

template <typename T>
class MpscQueue : private NonCopyable {
public:
    MpscQueue() = default;

    bool push(T item) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) {
                return false;
            }
            queue_.push_back(std::move(item));
        }
        cv_.notify_one();
        return true;
    }

    std::vector<T> waitPopBatch(size_t max_items,
                                std::chrono::microseconds linger) {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return closed_ || !queue_.empty(); });

        if (queue_.empty()) {
            return {};
        }

        if (linger.count() > 0 && queue_.size() < max_items && !closed_) {
            cv_.wait_for(lock, linger, [this, max_items] {
                return closed_ || queue_.size() >= max_items;
            });
        }

        const size_t count = std::min(max_items, queue_.size());
        std::vector<T> batch;
        batch.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            batch.push_back(std::move(queue_.front()));
            queue_.pop_front();
        }
        return batch;
    }

    void close() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closed_ = true;
        }
        cv_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<T> queue_;
    bool closed_ = false;
};

}  // namespace tinymq
