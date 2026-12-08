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

// LocalDeliverer 由 gateway.Hub 实现，用于把消息推送给连在本机的用户。
type LocalDeliverer interface {
	SendToLocalUser(userID string, pkt protocol.Packet) bool
}

// Service 负责协调消息落库、路由查询、跨网关转发和离线消息补拉。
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

// HandleChat 处理客户端发来的聊天包。
// 消息幂等落库成功后，给发送者返回一个 ACK 回执包。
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

	// 1. 幂等写入 MySQL（靠 msg_id 全局唯一索引去重）。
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

	// 如果是客户端重试发来的重复消息，直接回 ACK，不再重复投递给接收方。
	if !inserted {
		metrics.MessagesTotal.WithLabelValues(ChatTypeSingle, "duplicate").Inc()
		return protocol.Packet{
			Type:      protocol.TypeAck,
			MsgID:     pkt.MsgID,
			Seq:       pkt.Seq,
			Timestamp: pkt.Timestamp,
		}, nil
	}

	// 2. 查路由并投递到接收方所在的网关。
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

	// 情况 A：用户不在线 -> 消息已存进 MySQL，等用户上线后发 sync 补拉。
	if targetNode == "" {
		metrics.MessagesTotal.WithLabelValues(chatType, "offline").Inc()
		return
	}

	// 情况 B：用户就连接在当前这台网关 -> 直接塞进本机用户的发送队列。
	if targetNode == s.nodeID {
		if ok := s.local.SendToLocalUser(targetUserID, pkt); ok { // 这里是直接塞进了本机 bob 的发件箱
			metrics.MessagesTotal.WithLabelValues(chatType, "delivered_local").Inc()
		} else {
			metrics.MessagesTotal.WithLabelValues(chatType, "offline").Inc()
		}
		return
	}

	// 情况 C：用户在另一台网关 -> 先查目标节点是否存活，活着就写入目标节点的 Redis Stream。
	alive, err := s.registry.IsNodeAlive(ctx, targetNode)
	if err != nil || !alive {
		log.Printf("[message] target gateway=%s is dead/unreachable for user=%s, degraded to offline", targetNode, targetUserID)
		metrics.MessagesTotal.WithLabelValues(chatType, "node_down_degraded").Inc()
		return
	}

	if s.transport != nil {
		if err := s.transport.PublishToGateway(ctx, targetNode, pkt); err != nil { // 写进对方redis
			log.Printf("[message] publish to stream gw=%s failed: %v (degraded to offline)", targetNode, err)
			metrics.MessagesTotal.WithLabelValues(chatType, "stream_error").Inc()
			return
		}
		metrics.MessagesTotal.WithLabelValues(chatType, "forwarded_stream").Inc()
	}
}

func (s *Service) handleGroupChat(ctx context.Context, pkt protocol.Packet) (protocol.Packet, error) {

	// 找群里都有什么人
	members, err := s.store.ListGroupMembers(ctx, pkt.GroupID)
	if err != nil {
		return protocol.Packet{}, fmt.Errorf("list group members: %w", err)
	}

	// 校验发送者权限
	if !slices.Contains(members, pkt.From) {
		return protocol.Packet{}, fmt.Errorf("sender is not a member of the group")
	}

	msg := &Message{
		MsgID: pkt.MsgID, ChatType: ChatTypeGroup, GroupID: pkt.GroupID,
		FromUserID: pkt.From, Content: pkt.Content,
		CreatedAt: time.UnixMilli(pkt.Timestamp).UTC(),
	}

	// 幂等存入，写扩散=1
	inserted, err := s.store.SaveIdempotent(ctx, msg)
	if err != nil {
		return protocol.Packet{}, err
	}
	pkt.Seq = msg.ID
	pkt.Timestamp = msg.CreatedAt.UnixMilli()

	// 新消息复用单聊逻辑发送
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
