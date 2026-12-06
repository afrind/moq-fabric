// SPDX-FileCopyrightText: Copyright (c) 2024 Cisco Systems
// SPDX-License-Identifier: BSD-2-Clause
#pragma once

#include <optional>
#include <string>
#include <vector>

namespace moq::fabric {

    /// Canonical form of a numeric IPv4 or IPv6 address. Empty for a host name. Does not query DNS.
    std::optional<std::string> CanonicalAddress(const std::string& host);

    /// Blocking lookup. Canonical numeric addresses in resolver order, or empty when host does not resolve.
    std::vector<std::string> ResolveHost(const std::string& host);

} // namespace moq::fabric
