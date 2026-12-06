// SPDX-FileCopyrightText: Copyright (c) 2024 Cisco Systems
// SPDX-License-Identifier: BSD-2-Clause
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

namespace moq::fabric {

    /**
     * @brief Work queue and timers for the fabric thread
     *
     * @details The packet loop calls RunReady() and NextDelay() from its callback. Post() is the only
     *      method that is safe to call from another thread. RunSync() waits for the fabric thread.
     */
    class Executor
    {
      public:
        using Clock = std::chrono::steady_clock;
        /// Deadline plus a sequence number. It is also the timer's key, so Cancel() is one erase.
        using TimerId = std::pair<Clock::time_point, std::uint64_t>;

        /// wake interrupts the loop's wait so that posted work runs promptly.
        explicit Executor(std::function<void()> wake);

        bool InLoopThread() const { return std::this_thread::get_id() == loop_thread_.load(); }

        void Post(std::function<void()> fn);

        /// Runs fn on the fabric thread and waits for it. Runs inline on the fabric thread. Returns
        /// without running fn once the executor is stopped.
        void RunSync(std::function<void()> fn);

        /// Fabric thread only.
        TimerId Schedule(std::chrono::milliseconds delay, std::function<void()> fn);
        void Cancel(TimerId id);

        // Called by the packet loop.
        void BindToCurrentThread() { loop_thread_.store(std::this_thread::get_id()); }
        void RunReady();
        /// Zero when posted work is waiting. Empty when there is nothing to wait for.
        std::optional<std::chrono::microseconds> NextDelay() const;

        /// Drops queued work, stops RunReady() and wake calls, and releases RunSync() callers.
        void Stop();

      private:
        std::function<void()> wake_;
        std::atomic<std::thread::id> loop_thread_{};

        mutable std::mutex mutex_;
        std::condition_variable done_cv_;
        std::vector<std::function<void()>> queue_;
        bool stopped_{ false };

        std::map<TimerId, std::function<void()>> timers_;
        std::uint64_t next_timer_seq_{ 1 };
    };

} // namespace moq::fabric
