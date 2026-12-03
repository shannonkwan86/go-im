package message

import (
	"context"
	"fmt"
	"log"
	"slices"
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
	start := time.Now()
	defer func() { metrics.MessageDeliveryDuration.Observe(time.Since(start).Seconds()) }()
	if pkt.MsgID == "" {
		pkt.MsgID = uuid.NewString()
	}
	pkt = protocol.Packet{
		Type: protocol.TypeChat, MsgID: pkt.MsgID, From: fromUserID,
		To: pkt.To, GroupID: pkt.GroupID, Content: pkt.Content,
		Timestamp: start.UTC().Truncate(time.Millisecond).UnixMilli(),
	}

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
		CreatedAt:  time.UnixMilli(pkt.Timestamp).UTC(),
	}
	inserted, err := s.store.SaveIdempotent(ctx, msg)
	if err != nil {
		metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "persist_error").Inc()
		return protocol.Packet{}, err
	}
	pkt.Seq = msg.ID
	pkt.Timestamp = msg.CreatedAt.UnixMilli()

	// If duplicate retry, return ACK directly without re-delivering.
	if !inserted {
		metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "duplicate").Inc()
		return protocol.Packet{
			Type:      protocol.TypeAck,
			MsgID:     pkt.MsgID,
			Seq:       pkt.Seq,
			Timestamp: pkt.Timestamp,
		}, nil
	}

	// 2. Route to recipient's gateway.
	s.deliverToUser(ctx, pkt.To, pkt)

	return protocol.Packet{
		Type:      protocol.TypeAck,
		MsgID:     pkt.MsgID,
		Seq:       pkt.Seq,
		Timestamp: pkt.Timestamp,
	}, nil
}

func (s *Service) deliverToUser(ctx context.Context, targetUserID string, pkt protocol.Packet) {
	chatType := ChatTypeSingle
	if pkt.GroupID != "" {
		chatType = ChatTypeGroup
	}
	targetNode, err := s.sessions.GetUserGateway(ctx, targetUserID)
	if err != nil {
		log.Printf("[message] lookup session failed for user=%s: %v (degraded to offline)", targetUserID, err)
		metrics.MessagesTotal.WithLabelValues(chatType, "offline_degraded").Inc()
		return
	}

	// Case A: User is offline -> message is already persisted in MySQL for offline pull.
	if targetNode == "" {
		metrics.MessagesTotal.WithLabelValues(chatType, "offline").Inc()
		return
	}

	// Case B: User is on this gateway instance -> push directly to local send queue.
	if targetNode == s.nodeID {
		if ok := s.local.SendToLocalUser(targetUserID, pkt); ok {
			metrics.MessagesTotal.WithLabelValues(chatType, "delivered_local").Inc()
		} else {
			metrics.MessagesTotal.WithLabelValues(chatType, "offline").Inc()
		}
		return
	}

	// Case C: User is on another gateway instance -> check liveness & publish to target Redis Stream.
	alive, err := s.registry.IsNodeAlive(ctx, targetNode)
	if err != nil || !alive {
		log.Printf("[message] target gateway=%s is dead/unreachable for user=%s, degraded to offline", targetNode, targetUserID)
		metrics.MessagesTotal.WithLabelValues(chatType, "node_down_degraded").Inc()
		return
	}

	if s.transport != nil {
		if err := s.transport.PublishToGateway(ctx, targetNode, pkt); err != nil {
			log.Printf("[message] publish to stream gw=%s failed: %v (degraded to offline)", targetNode, err)
			metrics.MessagesTotal.WithLabelValues(chatType, "stream_error").Inc()
			return
		}
		metrics.MessagesTotal.WithLabelValues(chatType, "forwarded_stream").Inc()
	}
}

func (s *Service) handleGroupChat(ctx context.Context, pkt protocol.Packet) (protocol.Packet, error) {
	members, err := s.store.ListGroupMembers(ctx, pkt.GroupID)
	if err != nil {
		return protocol.Packet{}, fmt.Errorf("list group members: %w", err)
	}
	if !slices.Contains(members, pkt.From) {
		return protocol.Packet{}, fmt.Errorf("sender is not a member of the group")
	}

	msg := &Message{
		MsgID: pkt.MsgID, ChatType: ChatTypeGroup, GroupID: pkt.GroupID,
		FromUserID: pkt.From, Content: pkt.Content,
		CreatedAt: time.UnixMilli(pkt.Timestamp).UTC(),
	}
	inserted, err := s.store.SaveIdempotent(ctx, msg)
	if err != nil {
		return protocol.Packet{}, err
	}
	pkt.Seq = msg.ID
	pkt.Timestamp = msg.CreatedAt.UnixMilli()
	if inserted {
		for _, memberID := range members {
			if memberID != pkt.From {
				memberPkt := pkt
				memberPkt.To = memberID
				s.deliverToUser(ctx, memberID, memberPkt)
			}
		}
	}
	return protocol.Packet{Type: protocol.TypeAck, MsgID: pkt.MsgID, Seq: pkt.Seq, Timestamp: pkt.Timestamp}, nil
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
			To:        userID,
			GroupID:   m.GroupID,
			Content:   m.Content,
			Timestamp: m.CreatedAt.UnixMilli(),
		})
	}
	return packets, nil
}
