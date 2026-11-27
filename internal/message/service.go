package message

import (
	"context"
	"fmt"
	"log"
	"time"

	"go-im/internal/metrics"
	"go-im/internal/protocol"
	"go-im/internal/registry"
	"go-im/internal/session"

	"github.com/google/uuid"
)

// LocalDeliverer is implemented by gateway.Hub to push a packet to a locally connected user.
type LocalDeliverer interface {
	SendToLocalUser(userID string, pkt protocol.Packet) bool
}

// Service coordinates message persistence, routing, cross-gateway forwarding, and offline sync.
type Service struct {
	nodeID    string
	store     Store
	sessions  session.Manager
	registry  registry.Registry
	transport StreamTransport
	local     LocalDeliverer
}

func NewService(
	nodeID string,
	store Store,
	sessions session.Manager,
	reg registry.Registry,
	transport StreamTransport,
	local LocalDeliverer,
) *Service {
	return &Service{
		nodeID:    nodeID,
		store:     store,
		sessions:  sessions,
		registry:  reg,
		transport: transport,
		local:     local,
	}
}

// HandleChat processes an incoming chat packet from a connected client.
// It returns an ACK packet for the sender once the message is idempotently persisted.
func (s *Service) HandleChat(ctx context.Context, fromUserID string, pkt protocol.Packet) (protocol.Packet, error) {
	if pkt.MsgID == "" {
		pkt.MsgID = uuid.NewString()
	}
	if pkt.Timestamp == 0 {
		pkt.Timestamp = time.Now().UnixMilli()
	}
	pkt.From = fromUserID

	if pkt.GroupID != "" {
		return s.handleGroupChat(ctx, pkt)
	}
	return s.handleSingleChat(ctx, pkt)
}

func (s *Service) handleSingleChat(ctx context.Context, pkt protocol.Packet) (protocol.Packet, error) {
	if pkt.To == "" {
		return protocol.Packet{}, fmt.Errorf("missing target user 'to'")
	}

	// 1. Idempotent persistence in MySQL (unique msg_id).
	msg := &Message{
		MsgID:      pkt.MsgID,
		ChatType:   ChatTypeSingle,
		FromUserID: pkt.From,
		ToUserID:   pkt.To,
		Content:    pkt.Content,
	}
	inserted, err := s.store.SaveIdempotent(ctx, msg)
	if err != nil {
		metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "persist_error").Inc()
		return protocol.Packet{}, err
	}
	pkt.Seq = msg.ID

	// If duplicate retry, return ACK directly without re-delivering.
	if !inserted {
		metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "duplicate").Inc()
		return protocol.Packet{
			Type:      protocol.TypeAck,
			MsgID:     pkt.MsgID,
			Seq:       pkt.Seq,
			Timestamp: time.Now().UnixMilli(),
		}, nil
	}

	// 2. Route to recipient's gateway.
	s.deliverToUser(ctx, pkt.To, pkt)

	return protocol.Packet{
		Type:      protocol.TypeAck,
		MsgID:     pkt.MsgID,
		Seq:       pkt.Seq,
		Timestamp: time.Now().UnixMilli(),
	}, nil
}

func (s *Service) deliverToUser(ctx context.Context, targetUserID string, pkt protocol.Packet) {
	targetNode, err := s.sessions.GetUserGateway(ctx, targetUserID)
	if err != nil {
		log.Printf("[message] lookup session failed for user=%s: %v (degraded to offline)", targetUserID, err)
		metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "offline_degraded").Inc()
		return
	}

	// Case A: User is offline -> message is already persisted in MySQL for offline pull.
	if targetNode == "" {
		metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "offline").Inc()
		return
	}

	// Case B: User is on this gateway instance -> push directly to local send queue.
	if targetNode == s.nodeID {
		if ok := s.local.SendToLocalUser(targetUserID, pkt); ok {
			metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "delivered_local").Inc()
		} else {
			metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "offline").Inc()
		}
		return
	}

	// Case C: User is on another gateway instance -> check liveness & publish to target Redis Stream.
	alive, err := s.registry.IsNodeAlive(ctx, targetNode)
	if err != nil || !alive {
		log.Printf("[message] target gateway=%s is dead/unreachable for user=%s, degraded to offline", targetNode, targetUserID)
		metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "node_down_degraded").Inc()
		return
	}

	if s.transport != nil {
		if err := s.transport.PublishToGateway(ctx, targetNode, pkt); err != nil {
			log.Printf("[message] publish to stream gw=%s failed: %v (degraded to offline)", targetNode, err)
			metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "stream_error").Inc()
			return
		}
		metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "forwarded_stream").Inc()
	}
}

func (s *Service) handleGroupChat(_ context.Context, _ protocol.Packet) (protocol.Packet, error) {
	// TODO(group-chat):
	// 1. Persist group message in MySQL with ChatTypeGroup & GroupID.
	// 2. Query s.store.ListGroupMembers(ctx, pkt.GroupID).
	// 3. Fan-out: for each member != pkt.From, call s.deliverToUser(ctx, memberID, pkt).
	return protocol.Packet{}, fmt.Errorf("group chat is not implemented in MVP yet (TODO)")
}

// PullOffline fetches persisted messages for userID with ID > lastSeq.
func (s *Service) PullOffline(ctx context.Context, userID string, lastSeq uint64) ([]protocol.Packet, error) {
	msgs, err := s.store.ListOfflineMessages(ctx, userID, lastSeq, 50)
	if err != nil {
		return nil, err
	}
	packets := make([]protocol.Packet, 0, len(msgs))
	for _, m := range msgs {
		packets = append(packets, protocol.Packet{
			Type:      protocol.TypeChat,
			MsgID:     m.MsgID,
			Seq:       m.ID,
			From:      m.FromUserID,
			To:        m.ToUserID,
			GroupID:   m.GroupID,
			Content:   m.Content,
			Timestamp: m.CreatedAt.UnixMilli(),
		})
	}
	return packets, nil
}
