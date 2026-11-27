package message_test

import (
	"context"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go-im/internal/gateway"
	"go-im/internal/message"
	"go-im/internal/protocol"

	"github.com/gorilla/websocket"
)

// --- Minimal in-memory fakes for unit testing without Docker ---

type memStore struct {
	mu      sync.Mutex
	nextID  uint64
	byMsgID map[string]message.Message
	list    []message.Message
	groups  map[string][]string
}

func newMemStore() *memStore {
	return &memStore{byMsgID: make(map[string]message.Message)}
}

func (s *memStore) SaveIdempotent(_ context.Context, msg *message.Message) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.byMsgID[msg.MsgID]; ok {
		msg.ID = existing.ID
		return false, nil
	}
	s.nextID++
	msg.ID = s.nextID
	msg.CreatedAt = time.Now()
	s.byMsgID[msg.MsgID] = *msg
	s.list = append(s.list, *msg)
	return true, nil
}

func (s *memStore) ListOfflineMessages(_ context.Context, userID string, afterSeq uint64, limit int) ([]message.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var res []message.Message
	for _, m := range s.list {
		groupMessage := m.ChatType == message.ChatTypeGroup && m.FromUserID != userID && slices.Contains(s.groups[m.GroupID], userID)
		if m.ID > afterSeq && (m.ToUserID == userID || groupMessage) {
			res = append(res, m)
			if len(res) >= limit {
				break
			}
		}
	}
	return res, nil
}

func (s *memStore) ListGroupMembers(_ context.Context, groupID string) ([]string, error) {
	return s.groups[groupID], nil
}

type memSession struct {
	mu    sync.RWMutex
	users map[string]string
}

func newMemSession() *memSession {
	return &memSession{users: make(map[string]string)}
}

func (m *memSession) Bind(_ context.Context, userID, nodeID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prev := m.users[userID]
	m.users[userID] = nodeID
	return prev, nil
}

func (m *memSession) Unbind(_ context.Context, userID, nodeID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.users[userID] == nodeID {
		delete(m.users, userID)
	}
	return nil
}

func (m *memSession) Refresh(_ context.Context, userID, nodeID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.users[userID] = nodeID
	return nil
}

func (m *memSession) GetUserGateway(_ context.Context, userID string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.users[userID], nil
}

type memRegistry struct{}

func (memRegistry) Register(context.Context, string, string) error    { return nil }
func (memRegistry) StartHeartbeat(context.Context, string, string)    {}
func (memRegistry) Unregister(context.Context, string) error          { return nil }
func (memRegistry) IsNodeAlive(context.Context, string) (bool, error) { return true, nil }
func (memRegistry) ListNodes(context.Context) ([]string, error)       { return []string{"gw-1"}, nil }

func TestSingleChatIdempotencyAndOfflineSync(t *testing.T) {
	store := newMemStore()
	sess := newMemSession()
	hub := gateway.NewHub("gw-1", sess)
	svc := message.NewService("gw-1", store, sess, memRegistry{}, nil, hub)
	srv := gateway.NewServer("gw-1", hub, svc, 64)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws?uid="

	// 1. Alice and Bob connect.
	aliceConn, _, err := websocket.DefaultDialer.Dial(wsURL+"alice", nil)
	if err != nil {
		t.Fatalf("alice dial failed: %v", err)
	}
	defer aliceConn.Close()

	bobConn, _, err := websocket.DefaultDialer.Dial(wsURL+"bob", nil)
	if err != nil {
		t.Fatalf("bob dial failed: %v", err)
	}

	// Wait briefly for server-side registration.
	time.Sleep(50 * time.Millisecond)

	// 2. Alice sends a chat message to Bob.
	chatPkt := protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   "msg-001",
		To:      "bob",
		Content: "hello bob",
	}
	if err := aliceConn.WriteJSON(chatPkt); err != nil {
		t.Fatalf("alice send failed: %v", err)
	}

	// Alice should receive ACK with Seq=1.
	var ack protocol.Packet
	if err := aliceConn.ReadJSON(&ack); err != nil {
		t.Fatalf("alice read ack failed: %v", err)
	}
	if ack.Type != protocol.TypeAck || ack.MsgID != "msg-001" || ack.Seq != 1 {
		t.Fatalf("unexpected ack: %+v", ack)
	}

	// Bob should receive the chat message.
	var recv protocol.Packet
	if err := bobConn.ReadJSON(&recv); err != nil {
		t.Fatalf("bob read msg failed: %v", err)
	}
	if recv.Type != protocol.TypeChat || recv.From != "alice" || recv.Content != "hello bob" || recv.Seq != 1 {
		t.Fatalf("unexpected bob recv: %+v", recv)
	}

	// 3. Duplicate retry with same MsgID="msg-001" -> ACK returns same Seq=1, Bob does NOT receive a duplicate.
	if err := aliceConn.WriteJSON(chatPkt); err != nil {
		t.Fatalf("alice duplicate send failed: %v", err)
	}
	var dupAck protocol.Packet
	if err := aliceConn.ReadJSON(&dupAck); err != nil {
		t.Fatalf("alice read dup ack failed: %v", err)
	}
	if dupAck.Seq != 1 {
		t.Fatalf("expected idempotent seq=1, got %d", dupAck.Seq)
	}

	// 4. Bob disconnects; Alice sends an offline message; Bob reconnects and pulls offline messages.
	bobConn.Close()
	time.Sleep(50 * time.Millisecond)

	offlinePkt := protocol.Packet{
		Type:    protocol.TypeChat,
		MsgID:   "msg-002",
		To:      "bob",
		Content: "offline hello",
	}
	if err := aliceConn.WriteJSON(offlinePkt); err != nil {
		t.Fatalf("alice send offline msg failed: %v", err)
	}
	var ack2 protocol.Packet
	if err := aliceConn.ReadJSON(&ack2); err != nil {
		t.Fatalf("alice read ack2 failed: %v", err)
	}
	if ack2.Seq != 2 {
		t.Fatalf("expected seq=2, got %d", ack2.Seq)
	}

	bobConn2, _, err := websocket.DefaultDialer.Dial(wsURL+"bob", nil)
	if err != nil {
		t.Fatalf("bob reconnect failed: %v", err)
	}
	defer bobConn2.Close()

	if err := bobConn2.WriteJSON(protocol.Packet{Type: protocol.TypeSync, LastSeq: 1}); err != nil {
		t.Fatalf("bob sync failed: %v", err)
	}
	var synced protocol.Packet
	if err := bobConn2.ReadJSON(&synced); err != nil {
		t.Fatalf("bob read synced msg failed: %v", err)
	}
	if synced.MsgID != "msg-002" || synced.Content != "offline hello" {
		t.Fatalf("unexpected synced msg: %+v", synced)
	}
}

type capturedStream struct{ packets []protocol.Packet }

func (s *capturedStream) PublishToGateway(_ context.Context, _ string, pkt protocol.Packet) error {
	s.packets = append(s.packets, pkt)
	return nil
}

func (*capturedStream) StartConsumer(context.Context, string, func(context.Context, protocol.Packet) error) error {
	return nil
}

func TestGroupChatFanoutAndOfflineSync(t *testing.T) {
	ctx := context.Background()
	store, sess, stream := newMemStore(), newMemSession(), &capturedStream{}
	store.groups = map[string][]string{"g1": {"alice", "bob", "charlie"}}
	for _, user := range []string{"alice", "bob"} {
		_, _ = sess.Bind(ctx, user, "gw-2")
	}
	svc := message.NewService("gw-1", store, sess, memRegistry{}, stream, nil)
	pkt := protocol.Packet{Type: protocol.TypeChat, MsgID: "group-msg", GroupID: "g1"}
	for range 2 {
		if ack, err := svc.HandleChat(ctx, "alice", pkt); err != nil || ack.Type != protocol.TypeAck || ack.Seq != 1 {
			t.Fatalf("group ACK = %+v, %v", ack, err)
		}
	}
	if len(stream.packets) != 1 || stream.packets[0].To != "bob" || stream.packets[0].GroupID != "g1" {
		t.Fatalf("expected one packet for Bob, got %+v", stream.packets)
	}
	for _, user := range []string{"charlie", "alice", "outsider"} {
		synced, err := svc.PullOffline(ctx, user, 0)
		if err != nil {
			t.Fatal(err)
		}
		if user == "charlie" {
			if len(synced) != 1 || synced[0].MsgID != pkt.MsgID || synced[0].GroupID != pkt.GroupID {
				t.Fatalf("Charlie sync = %+v", synced)
			}
		} else if len(synced) != 0 {
			t.Fatalf("%s received group history: %+v", user, synced)
		}
	}
}
