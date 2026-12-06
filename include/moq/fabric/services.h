// SPDX-FileCopyrightText: Copyright (c) 2024 Cisco Systems
// SPDX-License-Identifier: BSD-2-Clause
#pragma once

#include <filesystem>
#include <functional>
#include <string>

namespace moq::fabric {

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
