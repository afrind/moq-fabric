// SPDX-FileCopyrightText: Copyright (c) 2024 Cisco Systems
// SPDX-License-Identifier: BSD-2-Clause
#pragma once

#include <filesystem>
#include <functional>
#include <string>
#include <vector>

namespace moq::fabric {

    /**
     * @brief Host name lookups that the fabric keeps off its network thread
     *
     * @details done may run on any thread. An empty list means the lookup failed.
     */
    class Resolver
    {
      public:
        virtual ~Resolver() = default;

        /// Numeric IPv4 or IPv6 addresses for host, in preference order.
        virtual void Resolve(const std::string& host, std::function<void(std::vector<std::string> addresses)> done) = 0;
    };

    /**
     * @brief File writes that the fabric keeps off its network thread
     *
     * @details done may run on any thread.
     */
    class FileWriter
    {
      public:
        virtual ~FileWriter() = default;

        /// Replaces the file at path with contents, so a reader sees either the old or the new file.
        virtual void Write(std::filesystem::path path, std::string contents, std::function<void(bool ok)> done) = 0;
    };

} // namespace moq::fabric
