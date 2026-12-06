// SPDX-FileCopyrightText: Copyright (c) 2024 Cisco Systems
// SPDX-License-Identifier: BSD-2-Clause

#include "executor.h"

namespace moq::fabric {

    Executor::Executor(std::function<void()> wake)
      : wake_(std::move(wake))
    {
    }

    void Executor::Post(std::function<void()> fn)
    {
        std::lock_guard lock(mutex_);
        if (stopped_) {
            return;
        }
        const bool was_empty = queue_.empty();
        queue_.push_back(std::move(fn));
        // A queue that already held work has a wake pending, and RunReady takes the whole queue.
        // Under the lock, so that Stop() returning means wake_ is no longer running.
        if (was_empty && wake_) {
            wake_();
        }
    }

    void Executor::RunSync(std::function<void()> fn)
    {
        if (InLoopThread()) {
            fn();
            return;
        }

        bool done = false;
        Post([&] {
            fn();
            std::lock_guard lock(mutex_);
            done = true;
            done_cv_.notify_all();
        });
        std::unique_lock lock(mutex_);
        done_cv_.wait(lock, [&] { return done || stopped_; });
    }

    Executor::TimerId Executor::Schedule(std::chrono::milliseconds delay, std::function<void()> fn)
    {
        const TimerId id{ Clock::now() + delay, next_timer_seq_++ };
        timers_.emplace(id, std::move(fn));
        return id;
    }

    void Executor::Cancel(TimerId id)
    {
        timers_.erase(id);
    }

    void Executor::RunReady()
    {
        std::vector<std::function<void()>> batch;
        {
            std::lock_guard lock(mutex_);
            if (stopped_) {
                return;
            }
            batch.swap(queue_);
        }
        for (auto& fn : batch) {
            fn();
        }

        // Timers scheduled by a callback here wait for the next pass, even with a zero delay.
        const auto now = Clock::now();
        while (!timers_.empty() && timers_.begin()->first.first <= now) {
            auto node = timers_.extract(timers_.begin());
            node.mapped()();
        }
    }

    std::optional<std::chrono::microseconds> Executor::NextDelay() const
    {
        {
            std::lock_guard lock(mutex_);
            if (!queue_.empty()) {
                return std::chrono::microseconds(0);
            }
        }
        if (timers_.empty()) {
            return std::nullopt;
        }
        const auto delay = timers_.begin()->first.first - Clock::now();
        if (delay <= Clock::duration::zero()) {
            return std::chrono::microseconds(0);
        }
        return std::chrono::ceil<std::chrono::microseconds>(delay);
    }

    void Executor::Stop()
    {
        std::vector<std::function<void()>> dropped;
        {
            std::lock_guard lock(mutex_);
            stopped_ = true;
            dropped.swap(queue_);
        }
        done_cv_.notify_all();
    }

} // namespace moq::fabric
