package message_test

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"go-im/config"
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
		*msg = existing
		return false, nil
	}
	s.nextID++
	msg.ID = s.nextID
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
	users map[string][2]string
}

func newMemSession() *memSession {
	return &memSession{users: make(map[string][2]string)}
}

func (m *memSession) Bind(_ context.Context, userID, nodeID, connID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prev := m.users[userID]
	m.users[userID] = [2]string{nodeID, connID}
	return prev[0], nil
}

func (m *memSession) Unbind(_ context.Context, userID, nodeID, connID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.users[userID] == [2]string{nodeID, connID} {
		delete(m.users, userID)
	}
	return nil
}

func (m *memSession) Refresh(context.Context, string, string, string) error { return nil }

func (m *memSession) GetUserGateway(_ context.Context, userID string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.users[userID][0], nil
}

type memRegistry struct{}

func (memRegistry) Register(context.Context, string, string) error                 { return nil }
func (memRegistry) StartHeartbeat(context.Context, string, string) <-chan struct{} { return nil }
func (memRegistry) Unregister(context.Context, string) error                       { return nil }
func (memRegistry) IsNodeAlive(context.Context, string) (bool, error)              { return true, nil }
func (memRegistry) ListNodes(context.Context) ([]string, error)                    { return []string{"gw-1"}, nil }

func TestSingleChatIdempotencyAndOfflineSync(t *testing.T) {
	store := newMemStore()
	sess := newMemSession()
	hub := gateway.NewHub("gw-1", sess)
	svc := message.NewService("gw-1", store, sess, memRegistry{}, nil, hub)
	srv := gateway.NewServer("gw-1", hub, svc, 64)
	cfg := config.Load()
	cfg.AuthSecret = ""
	cfg.AllowInsecureDevAuth = true
	srv.ConfigureWebSocket(cfg)

	// 1. Alice and Bob connect.
	aliceConn, _ := dialServiceGateway(t, srv.Handler(), "alice")
	bobConn, disconnectBob := dialServiceGateway(t, srv.Handler(), "bob")
	expectServicePong(t, bobConn) // Registration completes before the gateway handles ping.
	expectServicePong(t, aliceConn)

	// 2. Alice sends a chat message to Bob.
	chatPkt := protocol.Packet{
		Type:      protocol.TypeChat,
		MsgID:     "msg-001",
		To:        "bob",
		Content:   "hello bob",
		Timestamp: 1,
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

	if recv.Timestamp <= 1 || ack.Timestamp != recv.Timestamp {
		t.Fatalf("server timestamps differ: ACK=%d delivery=%d", ack.Timestamp, recv.Timestamp)
	}
	// 3. Duplicate retry with same MsgID="msg-001" -> ACK returns same Seq=1, Bob does NOT receive a duplicate.
	if err := aliceConn.WriteJSON(chatPkt); err != nil {
		t.Fatalf("alice duplicate send failed: %v", err)
	}
	var dupAck protocol.Packet
	if err := aliceConn.ReadJSON(&dupAck); err != nil {
		t.Fatalf("alice read dup ack failed: %v", err)
	}
	if dupAck.Seq != 1 || dupAck.Timestamp != ack.Timestamp {
		t.Fatalf("unexpected retry ACK: %+v, original: %+v", dupAck, ack)
	}
	// The ACK orders the retry before Bob's ping. Any duplicate would arrive before the pong.
	expectServicePong(t, bobConn)

	// 4. Bob disconnects; Alice sends an offline message; Bob reconnects and pulls offline messages.
	disconnectBob()
	if node, err := sess.GetUserGateway(t.Context(), "bob"); err != nil || node != "" {
		t.Fatalf("Bob's session after disconnect = %q, %v; want offline", node, err)
	}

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

	bobConn2, _ := dialServiceGateway(t, srv.Handler(), "bob")

	if err := bobConn2.WriteJSON(protocol.Packet{Type: protocol.TypeSync, LastSeq: 1}); err != nil {
		t.Fatalf("bob sync failed: %v", err)
	}
	var synced protocol.Packet
	if err := bobConn2.ReadJSON(&synced); err != nil {
		t.Fatalf("bob read synced msg failed: %v", err)
	}
	if synced.MsgID != "msg-002" || synced.Content != "offline hello" || synced.Timestamp != ack2.Timestamp {
		t.Fatalf("unexpected synced msg: %+v", synced)
	}
}

type serviceUpgradeWriter struct {
	*httptest.ResponseRecorder
	conn   net.Conn
	reader *bufio.Reader
}

func (w serviceUpgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, bufio.NewReadWriter(w.reader, bufio.NewWriter(w.conn)), nil
}

func dialServiceGateway(t *testing.T, handler http.Handler, uid string) (*websocket.Conn, func()) {
	t.Helper()
	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer server.Close()
		reader := bufio.NewReader(server)
		req, err := http.ReadRequest(reader)
		if err != nil {
			t.Errorf("read upgrade request: %v", err)
			return
		}
		handler.ServeHTTP(serviceUpgradeWriter{httptest.NewRecorder(), server, reader}, req)
	}()
	disconnect := func() {
		_ = client.Close()
		_ = server.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("WebSocket handler did not exit")
		}
	}
	t.Cleanup(disconnect)
	dialer := websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
		NetDialContext:   func(context.Context, string, string) (net.Conn, error) { return client, nil },
	}
	conn, _, err := dialer.Dial("ws://gateway.test/ws?uid="+url.QueryEscape(uid), nil)
	if err != nil {
		t.Fatalf("dial for %s: %v", uid, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := client.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn, disconnect
}

func expectServicePong(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	if err := conn.WriteJSON(protocol.Packet{Type: protocol.TypePing}); err != nil {
		t.Fatal(err)
	}
	var pkt protocol.Packet
	if err := conn.ReadJSON(&pkt); err != nil || pkt.Type != protocol.TypePong {
		t.Fatalf("read after ping = %+v, %v; want pong", pkt, err)
	}
}

type capturedStream struct{ packets []protocol.Packet }

func (s *capturedStream) PublishToGateway(_ context.Context, _ string, pkt protocol.Packet) error {
	s.packets = append(s.packets, pkt)
	return nil
}

func TestGroupChatFanoutAndOfflineSync(t *testing.T) {
	ctx := context.Background()
	store, sess, stream := newMemStore(), newMemSession(), &capturedStream{}
	store.groups = map[string][]string{"g1": {"alice", "bob", "charlie"}}
	for _, user := range []string{"alice", "bob"} {
		_, _ = sess.Bind(ctx, user, "gw-2", "remote-connection")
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
