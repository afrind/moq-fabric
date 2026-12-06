// SPDX-FileCopyrightText: Copyright (c) 2024 Cisco Systems
// SPDX-License-Identifier: BSD-2-Clause
#pragma once

#include <moq/fabric/services.h>

#include <condition_variable>
#include <deque>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <thread>

namespace moq::fabric {

    /// Writes contents to a temporary file and renames it over path.
    bool ReplaceFile(const std::filesystem::path& path, const std::string& contents);

    /**
     * @brief The default Resolver and FileWriter
     *
     * @details One thread runs lookups and writes in the order they arrive. Destruction finishes the
     *      queued work, then joins the thread.
     */
    class HelperThread final
      : public Resolver
      , public FileWriter
    {
      public:
        HelperThread();
        ~HelperThread() override;

        HelperThread(const HelperThread&) = delete;
        HelperThread& operator=(const HelperThread&) = delete;

        void Resolve(const std::string& host, std::function<void(std::vector<std::string> addresses)> done) override;
        void Write(std::filesystem::path path, std::string contents, std::function<void(bool ok)> done) override;

      private:
        void Enqueue(std::function<void()> job);
        void Run();

        std::mutex mutex_;
        std::condition_variable cv_;
        std::deque<std::function<void()>> jobs_;
        bool stop_{ false };
        std::thread thread_;
    };

} // namespace moq::fabric
