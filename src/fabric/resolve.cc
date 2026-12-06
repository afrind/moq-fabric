// SPDX-FileCopyrightText: Copyright (c) 2024 Cisco Systems
// SPDX-License-Identifier: BSD-2-Clause

#include "resolve.h"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#endif

#include <algorithm>

namespace moq::fabric {

    std::optional<std::string> CanonicalAddress(const std::string& host)
    {
        char text[INET6_ADDRSTRLEN] = {};
        in_addr v4{};
        in6_addr v6{};
        if (inet_pton(AF_INET, host.c_str(), &v4) == 1) {
            inet_ntop(AF_INET, &v4, text, sizeof(text));
            return text;
        }
        if (inet_pton(AF_INET6, host.c_str(), &v6) == 1) {
            inet_ntop(AF_INET6, &v6, text, sizeof(text));
            return text;
        }
        return std::nullopt;
    }

    std::vector<std::string> ResolveHost(const std::string& host)
    {
        addrinfo hints{};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_DGRAM;
        addrinfo* result = nullptr;
        if (host.empty() || getaddrinfo(host.c_str(), nullptr, &hints, &result) != 0) {
            return {};
        }

        std::vector<std::string> addresses;
        for (auto* info = result; info != nullptr; info = info->ai_next) {
            char text[INET6_ADDRSTRLEN] = {};
            if (info->ai_family == AF_INET) {
                inet_ntop(AF_INET, &reinterpret_cast<sockaddr_in*>(info->ai_addr)->sin_addr, text, sizeof(text));
            } else if (info->ai_family == AF_INET6) {
                inet_ntop(AF_INET6, &reinterpret_cast<sockaddr_in6*>(info->ai_addr)->sin6_addr, text, sizeof(text));
            }
            if (text[0] != '\0' && std::find(addresses.begin(), addresses.end(), text) == addresses.end()) {
                addresses.emplace_back(text);
            }
        }
        freeaddrinfo(result);
        return addresses;
    }

} // namespace moq::fabric
