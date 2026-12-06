// SPDX-FileCopyrightText: Copyright (c) 2024 Cisco Systems
// SPDX-License-Identifier: BSD-2-Clause
#pragma once

#include <moq/fabric/types.h>

#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <utility>
#include <vector>

#include "forwarding_base.h"
#include "messages/data_header.h"
#include "peer_session.h"
#include "quic_transport.h"

namespace moq::fabric {

    /**
     * @brief Internal fabric engine
     *
     * @details Peer sessions call this directly. The public PeerManager forwards the application API here.
     */
    class Engine
    {
      public:
        friend class PeerSession;

        explicit Engine(Config config);
        ~Engine();

        void SetDelegate(Delegate* delegate);

        void NodeReceived(PeerSessionId peer_session_id, const NodeInfo& node_info, bool withdraw);
        void SubscribeInfoReceived(PeerSessionId peer_session_id,
                                    SubscribeInfo& subscribe_info,
                                    bool withdraw,
                                    bool ignore_sequence = false);
        /// source_gone withdraws the announce from every session. The source has left the node
        /// table, so one session's copy is not the whole advertisement.
        void AnnounceInfoReceived(PeerSessionId peer_session_id,
                                  const AnnounceInfo& announce_info,
                                  bool withdraw,
                                  bool source_gone = false);

        void SessionChanged(PeerSessionId peer_session_id,
                            PeerSession::StatusValue status,
                            const NodeInfo& remote_node_info);

        void ForwardPeerData(PeerSessionId peer_session_id,
                             bool is_new_stream,
                             uint64_t stream_id,
                             DataHeader data_header,
                             std::shared_ptr<const std::vector<uint8_t>> data,
                             uint64_t data_offset,
                             SendFlags eflags,
                             int open_attempts = 0);

        void Announce(const TrackName& name, Announcement kind, Encoding encoding, bool withdraw = false);
        void Subscribe(const TrackName& name, const SubscribeParams& params);
        void UpdateSubscribe(const TrackName& name, const SubscribeParams& params);
        void Unsubscribe(uint64_t track_fullname_hash);

        enum class NodeChannelStatus : uint8_t
        {
            kOk = 0,
            kErrorExists,
        };

        NodeChannelStatus CreateNodeChannel(NodeIdValueType node_id);
        NodeChannelStatus CloseNodeChannel(NodeIdValueType node_id);
        NodeChannelStatus SendToNodeChannel(NodeIdValueType node_id, std::span<const uint8_t> data);

        std::set<NodeIdValueType> GetOriginNodeId(FullName full_name);

        bool HasSubscribers(uint64_t track_fullname_hash) const;

        void ForwardingBaseSyncPeer(PeerSession& peer_session);
        void SnsReceived(PeerSession& peer_session, const SubscribeNodeSet& sns, bool withdraw = false);

        void CloseStream(PeerSessionId peer_session_id,
                         SubscribeNodeSetId sns,
                         uint64_t stream_id,
                         uint64_t track_fullname_hash,
                         StreamClose flag);

        void EndSubgroup(std::uint64_t track_full_name_hash,
                         uint64_t group_id,
                         uint64_t subgroup_id,
                         bool reset = false);

        void SendData(std::uint64_t track_full_name_hash,
                      uint8_t priority,
                      uint32_t ttl,
                      DataType type,
                      uint64_t group_id,
                      uint64_t subgroup_id,
                      std::shared_ptr<const std::vector<uint8_t>> data,
                      int open_attempts = 0);

        /// Copy of the current accepted and dialed sessions. Does not include withdrawn peers.
        std::vector<PeerSnapshot> Peers();

        /// Numeric node id assigned from the configured node id. Immutable after construction.
        std::uint64_t LocalNodeId() const { return node_info_.id; }

        /// The network thread. Every other method runs there.
        Executor& GetExecutor() { return *executor_; }

        PeerAdminResult AddPeer(const std::string& host,
                                std::uint16_t port,
                                std::optional<std::uint64_t> metric = std::nullopt);
        PeerAdminResult RemovePeer(const std::string& host, std::uint16_t port);
        PeerAdminResult RestartPeer(const std::string& host, std::uint16_t port);
        PeerAdminResult SetPeerMetric(const std::string& host, std::uint16_t port, std::uint64_t metric);

      private:
        void NewPeerConnection(const std::shared_ptr<QuicConnection>& connection);
        void PeerConnectionClosed(uint64_t session_id);
        std::chrono::milliseconds CheckInterval() const;
        /// Expires and saves subscribe sequences, then reschedules itself.
        void CheckSequences();
        /// Redials disconnected peers and starts queued dials, then reschedules itself.
        void CheckPeers();
        void LoadSubscribeSequences();
        void SaveSubscribeSequences();
        /// Drops subscribes for a source that left the node table and forwards the withdrawal.
        void ForwardWithdrawnSource(PeerSessionId from, NodeIdValueType source);

        /// Forwards a same-sequence subscribe toward the track publisher. One hop, so a mesh
        /// does not circulate the replay. The publisher notifies its delegate and stops.
        void RelayLiveSubscribe(PeerSessionId from, SubscribeInfo& subscribe_info);
        /// skip_if_accepted turns the dial into a remembered redial when the resolved host is already
        /// accepted, which is what AddPeer does for a numeric host.
        bool CreatePeerSession(const std::string& host,
                               uint16_t port,
                               std::optional<std::uint64_t> metric = std::nullopt,
                               bool skip_if_accepted = false);
        /// Resolves a named host through the resolver, then dials. A numeric host dials at once.
        void ResolveThenDial(const std::shared_ptr<PeerSession>& session, bool skip_if_accepted = false);
        void StartDial(const std::shared_ptr<PeerSession>& session);
        /// Moves a dialed session to the map key that matches its connection id.
        void Rekey(const std::shared_ptr<PeerSession>& session);
        void UpdateSessionMetric(const std::shared_ptr<PeerSession>& session, std::uint64_t metric);
        /// Run path selection again after a session metric changes and move subscribers whose next hop changed.
        void RecomputeBestPaths();
        /// Sends stored nodes, appending this session's path metric.
        void SendKnownNodes(PeerSession& peer_session);

        struct LocatedPeer
        {
            std::shared_ptr<PeerSession> session;
            PeerSessionId key{ 0 };
            bool inbound{ false };
            bool exact{ false };
        };

        std::vector<LocatedPeer> LocatePeers(const std::string& host, std::uint16_t port);
        void RetireSession(const std::shared_ptr<PeerSession>& session, PeerSessionId map_key, bool erase);
        void ReconnectDialed(const std::shared_ptr<PeerSession>& session, PeerSessionId map_key);
        void DialAfterInboundLoss(const std::string& remote_host);
        void EraseRedial(const std::string& address);
        static std::string PeerAddressText(const std::string& host, std::uint16_t port);

        void PropagateNodeInfo(const NodeInfo& node_info, bool withdraw = false);
        void PropagateNodeInfo(PeerSessionId peer_session_id, const NodeInfo& node_info, bool withdraw = false);
        std::shared_ptr<PeerSession> GetPeerSession(PeerSessionId peer_session_id);

        /**
         * @brief Point new streams for one subscriber node at the peer now selected as best
         *
         * @details Streams already open stay on the peer that opened them until they end.
         */
        void MoveSubscriberToBest(NodeIdValueType node_id);

        /// A new subgroup that found no live egress. Sent again when one becomes current.
        struct HeldPublish
        {
            uint8_t priority{ 0 };
            uint32_t ttl{ 0 };
            DataType type{ DataType::kNewStream };
            uint64_t group_id{ 0 };
            uint64_t subgroup_id{ 0 };
            std::shared_ptr<const std::vector<uint8_t>> data;
        };

        void HoldPublish(std::uint64_t track_hash, HeldPublish publish);
        /// Send objects held for these tracks.
        void ReplayHeldPublishes(const std::vector<std::uint64_t>& tracks);
        void MoveClientTrack(std::uint64_t track_hash,
                             NodeIdValueType node_id,
                             const std::shared_ptr<PeerSession>& best,
                             const std::weak_ptr<PeerSession>& best_weak);
        void RetireClientEgress(std::uint64_t track_hash, PeerSessionId session_id, NodeIdValueType moved_node);
        void MovePeerEgress(NodeIdValueType node_id,
                            const std::shared_ptr<PeerSession>& best,
                            const std::weak_ptr<PeerSession>& best_weak);
        bool OtherSubscriberUses(const std::shared_ptr<PeerSession>& session,
                                 std::uint64_t track_hash,
                                 NodeIdValueType except_node);
        void ReleaseDrainedClient(std::uint64_t track_hash, PeerSessionId session_id);
        void ReleaseDrainedPeerEgress(PeerSessionId ingress_id, SubscribeNodeSetId sns, PeerSessionId egress_id);

        static void CloseFibStreams(ForwardingBase::FibEntry& entry);
        /// Tell the delegate that streams delivered from a purged session will not close on their own.
        void ClosePurgedStreams(PeerSessionId session_id, const ForwardingBase::SessionPurge& purged);

        bool stop_{ false };
        /// New subgroups skipped because every egress was drained or the stream open failed.
        std::map<std::uint64_t, std::vector<HeldPublish>> held_publish_;
        std::shared_ptr<ForwardingBase> info_base_;
        Delegate* delegate_{ nullptr };
        Config config_;
        NodeInfo node_info_;

        std::map<PeerSessionId, std::shared_ptr<PeerSession>> server_peer_sessions_;
        std::map<PeerSessionId, std::shared_ptr<PeerSession>> client_peer_sessions_;

        struct RedialPeer
        {
            std::optional<std::uint64_t> metric;
            /// The addresses that the host resolved to. An inbound session from one of them is this peer.
            std::vector<std::string> addresses;
        };

        /// Accepted peers to dial if their inbound session closes, by host as added and port.
        std::map<std::pair<std::string, std::uint16_t>, RedialPeer> inbound_redial_;

        struct PendingDial
        {
            std::string host;
            std::uint16_t port{ 0 };
            std::optional<std::uint64_t> metric;
        };

        /// Redials waiting for CheckPeers, so a close callback does not dial inline.
        std::vector<PendingDial> pending_dials_;
        // Parentheses stop a Windows max macro from rewriting this call.
        PeerSessionId next_placeholder_{ (std::numeric_limits<PeerSessionId>::max)() };

        /// Wraps fn so that it runs on the network thread. A call after shutdown is dropped.
        template<typename... Args>
        std::function<void(Args...)> OnNetworkThread(std::function<void(Args...)> fn)
        {
            return [endpoint = std::weak_ptr<QuicEndpoint>(endpoint_), fn = std::move(fn)](Args... args) {
                if (auto live = endpoint.lock()) {
                    live->GetExecutor().Post([fn, args...] { fn(args...); });
                }
            };
        }

        std::shared_ptr<QuicEndpoint> endpoint_;
        Executor* executor_{ nullptr };
        Executor::TimerId sequence_timer_{};
        Executor::TimerId peer_timer_{};

        std::shared_ptr<Resolver> resolver_;
        std::shared_ptr<FileWriter> file_writer_;
        /// What the sequence file holds. Empty when unknown, such as after a failed write.
        std::optional<std::vector<SavedSubscribeSequence>> saved_sequences_;
        bool sequence_write_pending_{ false };
    };

} // namespace moq::fabric
