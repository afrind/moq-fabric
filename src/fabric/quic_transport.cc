// SPDX-FileCopyrightText: Copyright (c) 2024 Cisco Systems
// SPDX-License-Identifier: BSD-2-Clause

#include "quic_transport.h"

#include <picoquic_bbr.h>
#include <picosocks.h>

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <future>
#include <random>
#include <stdexcept>

extern "C" void
picoquic_init_transport_parameters(picoquic_tp_t* tp);

namespace moq::fabric {
    namespace {
        constexpr char kAlpn[] = "moq-fabric";
        // Longer than the integration tests wait for a fallback subgroup. A quiet
        // Windows socket must not idle the via out before that send is drained.
        constexpr uint64_t kIdleTimeoutMs = 20000;
        constexpr uint64_t kKeepAliveUs = 1000000;
        constexpr auto kCloseDrain = std::chrono::milliseconds(250);

        bool IsBidirectional(uint64_t stream_id)
        {
            return (stream_id & PICOQUIC_STREAM_ID_UNIDIR) == 0;
        }

        // One counter for every endpoint. A relay that dials and accepts otherwise numbers both
        // connections from 1, and the engine treats that number as the session id.
        std::uint64_t NextConnectionId()
        {
            static std::atomic<std::uint64_t> next{ 1 };
            return next.fetch_add(1, std::memory_order_relaxed);
        }

        void ApplyTransportParameters(picoquic_quic_t* quic)
        {
            picoquic_tp_t tp;
            picoquic_init_transport_parameters(&tp);
            tp.max_datagram_frame_size = 1280;
            tp.max_idle_timeout = kIdleTimeoutMs;
            tp.max_ack_delay = 100000;
            tp.min_ack_delay = 1000;
            if (tp.initial_max_stream_data_uni == 0) {
                tp.initial_max_stream_data_uni = 1u << 20;
                tp.initial_max_stream_data_bidi_local = 1u << 20;
                tp.initial_max_stream_data_bidi_remote = 1u << 20;
                tp.initial_max_data = 16u << 20;
            }
            if (tp.initial_max_streams_uni < 512) {
                tp.initial_max_streams_bidi = 2048;
                tp.initial_max_streams_uni = 4096;
            }
            picoquic_set_default_tp(quic, &tp);
        }
    }

    QuicConnection::QuicConnection(std::shared_ptr<QuicEndpoint> endpoint, picoquic_cnx_t* cnx, uint64_t id)
      : endpoint_(std::move(endpoint))
      , cnx_(cnx)
      , id_(id)
    {
    }

    bool QuicConnection::Usable() const
    {
        if (cnx_ == nullptr || closing_) {
            return false;
        }
        assert(endpoint_->OnNetworkThread());
        return true;
    }

    void QuicConnection::SetHandlers(Handlers handlers)
    {
        std::lock_guard lock(handler_mutex_);
        handlers_ = std::move(handlers);
    }

    std::pair<std::string, uint16_t> QuicConnection::PeerAddress() const
    {
        if (!Usable()) {
            return { "", 0 };
        }
        struct sockaddr* addr = nullptr;
        picoquic_get_peer_addr(cnx_, &addr);
        if (addr == nullptr) {
            return { "", 0 };
        }
        char text[INET6_ADDRSTRLEN] = {};
        if (addr->sa_family == AF_INET) {
            const auto* in = reinterpret_cast<sockaddr_in*>(addr);
            inet_ntop(AF_INET, &in->sin_addr, text, sizeof(text));
            return { text, ntohs(in->sin_port) };
        }
        if (addr->sa_family == AF_INET6) {
            const auto* in6 = reinterpret_cast<sockaddr_in6*>(addr);
            inet_ntop(AF_INET6, &in6->sin6_addr, text, sizeof(text));
            return { text, ntohs(in6->sin6_port) };
        }
        return { "", 0 };
    }

    uint64_t QuicConnection::RttUs() const
    {
        return Usable() ? picoquic_get_rtt(cnx_) : 0;
    }

    std::shared_ptr<QuicStream> QuicConnection::OpenStream(bool bidirectional, uint8_t priority)
    {
        if (!Usable()) {
            return nullptr;
        }
        auto stream = std::make_shared<QuicStream>();
        stream->bidirectional = bidirectional;
        stream->id = picoquic_get_next_local_stream_id(cnx_, bidirectional ? 0 : 1);
        picoquic_set_stream_priority(cnx_, stream->id, priority);
        return stream;
    }

    std::shared_ptr<QuicStream> QuicConnection::OpenBidirectional(uint8_t priority)
    {
        return OpenStream(true, priority);
    }

    std::shared_ptr<QuicStream> QuicConnection::OpenUnidirectional(uint8_t priority)
    {
        return OpenStream(false, priority);
    }

    void QuicConnection::Send(uint64_t stream_id, std::span<const uint8_t> data, bool fin)
    {
        if (Usable()) {
            picoquic_add_to_stream(cnx_, stream_id, data.empty() ? nullptr : data.data(), data.size(), fin ? 1 : 0);
        }
    }

    void QuicConnection::SendDatagram(std::span<const uint8_t> data)
    {
        if (Usable() && !data.empty()) {
            picoquic_queue_datagram_frame(cnx_, data.size(), data.data());
        }
    }

    void QuicConnection::Reset(uint64_t stream_id)
    {
        if (Usable()) {
            picoquic_reset_stream(cnx_, stream_id, 0);
        }
    }

    void QuicConnection::StopSending(uint64_t stream_id)
    {
        if (Usable()) {
            picoquic_stop_sending(cnx_, stream_id, 0);
        }
    }

    void QuicConnection::Start()
    {
        if (Usable()) {
            picoquic_start_client_cnx(cnx_);
        }
    }

    void QuicConnection::Close()
    {
        if (Usable()) {
            closing_ = true;
            picoquic_set_callback(cnx_, nullptr, nullptr);
            picoquic_close(cnx_, 0);
            cnx_ = nullptr;
        }
        endpoint_->Release(id_);
    }

    int QuicConnection::Callback(picoquic_cnx_t*,
                                 uint64_t stream_id,
                                 uint8_t* bytes,
                                 size_t length,
                                 picoquic_call_back_event_t event,
                                 void* callback_ctx,
                                 void*)
    {
        auto* self = static_cast<QuicConnection*>(callback_ctx);
        if (self == nullptr || self->closing_) {
            return 0;
        }
        return self->OnEvent(stream_id, bytes, length, event);
    }

    int QuicConnection::OnEvent(uint64_t stream_id, uint8_t* bytes, size_t length, picoquic_call_back_event_t event)
    {
        Handlers handlers;
        {
            std::lock_guard lock(handler_mutex_);
            handlers = handlers_;
        }

        switch (event) {
            case picoquic_callback_ready:
                if (handlers.on_ready) {
                    handlers.on_ready();
                }
                break;
            case picoquic_callback_stream_data:
            case picoquic_callback_stream_fin:
                if (handlers.on_stream && (length > 0 || event == picoquic_callback_stream_fin)) {
                    std::vector<uint8_t> data;
                    if (bytes != nullptr && length > 0) {
                        data.assign(bytes, bytes + length);
                    }
                    handlers.on_stream(
                      stream_id, IsBidirectional(stream_id), std::move(data), event == picoquic_callback_stream_fin);
                }
                if (event == picoquic_callback_stream_fin && handlers.on_stream_closed) {
                    handlers.on_stream_closed(stream_id, StreamClose::kFin);
                }
                break;
            case picoquic_callback_datagram:
                if (handlers.on_datagram && bytes != nullptr && length > 0) {
                    handlers.on_datagram(std::vector<uint8_t>(bytes, bytes + length));
                }
                break;
            case picoquic_callback_stream_reset:
                if (handlers.on_stream_closed) {
                    handlers.on_stream_closed(stream_id, StreamClose::kReset);
                }
                break;
            case picoquic_callback_stop_sending:
                if (handlers.on_stream_closed) {
                    handlers.on_stream_closed(stream_id, StreamClose::kStopSending);
                }
                break;
            case picoquic_callback_close:
            case picoquic_callback_application_close:
            case picoquic_callback_stateless_reset:
                if (!closed_notified_) {
                    closed_notified_ = true;
                    closing_ = true;
                    // picoquic keeps the connection and calls back after this object can be freed.
                    if (cnx_ != nullptr) {
                        picoquic_set_callback(cnx_, nullptr, nullptr);
                    }
                    cnx_ = nullptr;
                    auto self = shared_from_this();
                    if (handlers.on_closed) {
                        handlers.on_closed();
                    }
                    endpoint_->Release(id_);
                    (void)self;
                }
                break;
            default:
                break;
        }
        return 0;
    }

    QuicEndpoint::QuicEndpoint(std::string cert_file, std::string key_file, uint16_t port, AcceptFn on_accept)
      : cert_file_(std::move(cert_file))
      , key_file_(std::move(key_file))
      , port_(port)
      , on_accept_(std::move(on_accept))
      , executor_([this] {
          if (thread_ != nullptr) {
              picoquic_wake_up_network_thread(thread_);
          }
      })
    {
        uint8_t reset_seed[PICOQUIC_RESET_SECRET_SIZE];
        std::random_device random;
        for (auto& byte : reset_seed) {
            byte = static_cast<uint8_t>(random());
        }

        // The limit covers dialed connections as well as accepted ones.
        quic_ = picoquic_create(100,
                                cert_file_.empty() ? nullptr : cert_file_.c_str(),
                                key_file_.empty() ? nullptr : key_file_.c_str(),
                                nullptr,
                                kAlpn,
                                &QuicEndpoint::ServerCallback,
                                this,
                                nullptr,
                                nullptr,
                                reset_seed,
                                picoquic_current_time(),
                                nullptr,
                                nullptr,
                                nullptr,
                                0);
        if (quic_ == nullptr) {
            throw std::runtime_error("Failed to create picoquic context; check the certificate and key files");
        }

        // No trust anchor is configured. picoquic then leaves peer-certificate checks disabled, which
        // is how relays with distinct certificates can peer. The local certificate is still loaded
        // from the path above and presented as this node's identity. TLS stays inside picoquic.
        picoquic_set_client_authentication(quic_, 0);

        picoquic_set_default_congestion_algorithm(quic_, picoquic_bbr_algorithm);
        picoquic_set_default_idle_timeout(quic_, kIdleTimeoutMs);
        picoquic_set_default_priority(quic_, 2);
        picoquic_set_default_datagram_priority(quic_, 1);
        ApplyTransportParameters(quic_);
    }

    std::shared_ptr<QuicEndpoint> QuicEndpoint::Create(const std::string& cert_file,
                                                       const std::string& key_file,
                                                       uint16_t port,
                                                       AcceptFn on_accept)
    {
        auto endpoint =
          std::shared_ptr<QuicEndpoint>(new QuicEndpoint(cert_file, key_file, port, std::move(on_accept)));
        endpoint->StartThread();
        return endpoint;
    }

    void QuicEndpoint::StartThread()
    {
        loop_params_ = {};
        loop_params_.local_port = port_;
        loop_params_.local_af = AF_UNSPEC;

        int loop_ret = 0;
        thread_ = picoquic_start_network_thread(quic_, &loop_params_, &QuicEndpoint::LoopCallback, this, &loop_ret);
        if (thread_ == nullptr) {
            throw std::runtime_error("Failed to start the picoquic network thread");
        }

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!thread_->thread_is_ready && thread_->return_code == 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (!thread_->thread_is_ready || thread_->return_code != 0) {
            throw std::runtime_error("picoquic network thread failed to bind");
        }
    }

    QuicEndpoint::~QuicEndpoint()
    {
        Shutdown();
    }

    void QuicEndpoint::Shutdown()
    {
        DrainCloses();
        executor_.Stop();
        if (thread_ != nullptr) {
            picoquic_delete_network_thread(thread_);
            thread_ = nullptr;
        }
        if (quic_ != nullptr) {
            picoquic_free(quic_);
            quic_ = nullptr;
        }
        std::lock_guard lock(connections_mutex_);
        for (auto& [id, connection] : connections_) {
            (void)id;
            if (connection) {
                connection->cnx_ = nullptr;
                connection->closing_ = true;
            }
        }
        connections_.clear();
    }

    void QuicEndpoint::DrainCloses()
    {
        if (thread_ == nullptr || OnNetworkThread()) {
            return;
        }
        std::promise<void> sent;
        auto future = sent.get_future();
        executor_.RunSync([&] {
            closes_sent_ = &sent;
            NotifyClosesSent();
        });
        future.wait_for(kCloseDrain);
        executor_.RunSync([this] { closes_sent_ = nullptr; });
    }

    void QuicEndpoint::NotifyClosesSent()
    {
        if (closes_sent_ == nullptr) {
            return;
        }
        // A closed connection stays in the disconnecting state until the loop sends its close.
        for (auto* cnx = picoquic_get_first_cnx(quic_); cnx != nullptr; cnx = picoquic_get_next_cnx(cnx)) {
            if (picoquic_get_cnx_state(cnx) == picoquic_state_disconnecting) {
                return;
            }
        }
        closes_sent_->set_value();
        closes_sent_ = nullptr;
    }

    void QuicEndpoint::Release(uint64_t id)
    {
        std::lock_guard lock(connections_mutex_);
        std::erase_if(connections_, [&](const auto& item) { return item.first == id; });
    }

    std::shared_ptr<QuicConnection> QuicEndpoint::Adopt(picoquic_cnx_t* cnx)
    {
        std::shared_ptr<QuicConnection> connection;
        {
            std::lock_guard lock(connections_mutex_);
            for (const auto& [id, existing] : connections_) {
                (void)id;
                if (existing && existing->cnx_ == cnx) {
                    return nullptr;
                }
            }
            connection = std::shared_ptr<QuicConnection>(new QuicConnection(shared_from_this(), cnx, NextConnectionId()));
            connections_.emplace_back(connection->Id(), connection);
        }

        picoquic_set_callback(cnx, &QuicConnection::Callback, connection.get());
        picoquic_enable_keep_alive(cnx, kKeepAliveUs);
        picoquic_set_feedback_loss_notification(cnx, 1);
        if (on_accept_) {
            on_accept_(connection);
        }
        return connection;
    }

    int QuicEndpoint::ServerCallback(picoquic_cnx_t* cnx,
                                     uint64_t,
                                     uint8_t*,
                                     size_t,
                                     picoquic_call_back_event_t event,
                                     void* callback_ctx,
                                     void*)
    {
        auto* endpoint = static_cast<QuicEndpoint*>(callback_ctx);
        if (endpoint == nullptr) {
            return 0;
        }
        if (event == picoquic_callback_almost_ready || event == picoquic_callback_ready) {
            if (auto created = endpoint->Adopt(cnx); created && event == picoquic_callback_ready) {
                created->OnEvent(0, nullptr, 0, picoquic_callback_ready);
            }
        }
        return 0;
    }

    int QuicEndpoint::LoopCallback(picoquic_quic_t*,
                                   picoquic_packet_loop_cb_enum cb_mode,
                                   void* callback_ctx,
                                   void* callback_arg)
    {
        auto* endpoint = static_cast<QuicEndpoint*>(callback_ctx);
        if (endpoint == nullptr) {
            return 0;
        }
        if (cb_mode == picoquic_packet_loop_ready) {
            endpoint->executor_.BindToCurrentThread();
            // Poll this queue before each wait. A posted send then runs even when the
            // Windows wait returns a socket event instead of the wake event.
            if (callback_arg != nullptr) {
                static_cast<picoquic_packet_loop_options_t*>(callback_arg)->do_time_check = 1;
            }
            return 0;
        }

        if (cb_mode == picoquic_packet_loop_wake_up || cb_mode == picoquic_packet_loop_after_receive ||
            cb_mode == picoquic_packet_loop_after_send || cb_mode == picoquic_packet_loop_time_check) {
            endpoint->executor_.RunReady();
            if (cb_mode == picoquic_packet_loop_after_send) {
                endpoint->NotifyClosesSent();
            }
            if (cb_mode == picoquic_packet_loop_time_check && callback_arg != nullptr) {
                auto* time_check = static_cast<packet_loop_time_check_arg_t*>(callback_arg);
                if (const auto delay = endpoint->executor_.NextDelay();
                    delay && delay->count() < time_check->delta_t) {
                    time_check->delta_t = delay->count();
                }
            }
        }
        return 0;
    }

    std::shared_ptr<QuicConnection> QuicEndpoint::Dial(const std::string& host,
                                                       uint16_t port,
                                                       QuicConnection::Handlers handlers)
    {
        assert(OnNetworkThread());
        sockaddr_storage address{};
        int is_name = 0;
        if (picoquic_get_server_address(host.c_str(), port, &address, &is_name) != 0 || address.ss_family == 0) {
            throw std::runtime_error("Failed to resolve peer " + host);
        }
        const char* sni = is_name ? host.c_str() : "localhost";

        picoquic_cnx_t* cnx = picoquic_create_cnx(quic_,
                                                  picoquic_null_connection_id,
                                                  picoquic_null_connection_id,
                                                  reinterpret_cast<struct sockaddr*>(&address),
                                                  picoquic_current_time(),
                                                  0,
                                                  sni,
                                                  kAlpn,
                                                  1);
        if (cnx == nullptr) {
            return nullptr;
        }

        auto connection = std::shared_ptr<QuicConnection>(new QuicConnection(shared_from_this(), cnx, NextConnectionId()));
        {
            std::lock_guard lock(connections_mutex_);
            connections_.emplace_back(connection->Id(), connection);
        }

        connection->SetHandlers(std::move(handlers));
        picoquic_set_callback(cnx, &QuicConnection::Callback, connection.get());
        picoquic_enable_keep_alive(cnx, kKeepAliveUs);
        picoquic_set_feedback_loss_notification(cnx, 1);
        return connection;
    }

} // namespace moq::fabric
