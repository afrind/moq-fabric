// SPDX-FileCopyrightText: Copyright (c) 2024 Cisco Systems
// SPDX-License-Identifier: BSD-2-Clause

#include "helper_thread.h"
#include "resolve.h"

#include <fstream>
#include <system_error>

namespace moq::fabric {

    bool ReplaceFile(const std::filesystem::path& path, const std::string& contents)
    {
        std::error_code ec;
        if (const auto parent = path.parent_path(); !parent.empty()) {
            std::filesystem::create_directories(parent, ec);
        }

        const auto temporary = std::filesystem::path(path.string() + ".tmp");
        {
            std::ofstream out(temporary, std::ios::trunc | std::ios::binary);
            if (!out) {
                return false;
            }
            out << contents;
            out.close();
            if (!out) {
                std::filesystem::remove(temporary, ec);
                return false;
            }
        }

        std::filesystem::rename(temporary, path, ec);
        if (ec) {
            std::filesystem::remove(temporary, ec);
            return false;
        }
        return true;
    }

    HelperThread::HelperThread()
      : thread_([this] { Run(); })
    {
    }

    HelperThread::~HelperThread()
    {
        {
            std::lock_guard lock(mutex_);
            stop_ = true;
        }
        cv_.notify_one();
        thread_.join();
    }

    void HelperThread::Resolve(const std::string& host, std::function<void(std::vector<std::string> addresses)> done)
    {
        Enqueue([host, done = std::move(done)] { done(ResolveHost(host)); });
    }

    void HelperThread::Write(std::filesystem::path path, std::string contents, std::function<void(bool ok)> done)
    {
        Enqueue([path = std::move(path), contents = std::move(contents), done = std::move(done)] {
            done(ReplaceFile(path, contents));
        });
    }

    void HelperThread::Enqueue(std::function<void()> job)
    {
        {
            std::lock_guard lock(mutex_);
            if (stop_) {
                return;
            }
            jobs_.push_back(std::move(job));
        }
        cv_.notify_one();
    }

    void HelperThread::Run()
    {
        while (true) {
            std::function<void()> job;
            {
                std::unique_lock lock(mutex_);
                cv_.wait(lock, [this] { return stop_ || !jobs_.empty(); });
                if (jobs_.empty()) {
                    return;
                }
                job = std::move(jobs_.front());
                jobs_.pop_front();
            }
            job();
        }
    }

} // namespace moq::fabric
