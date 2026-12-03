package gateway

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go-im/config"
	"go-im/internal/message"
	"go-im/internal/protocol"

	"github.com/gorilla/websocket"
)

type packetHandlerStub struct {
	chat func(context.Context, string, protocol.Packet) (protocol.Packet, error)
	pull func(context.Context, string, uint64) ([]protocol.Packet, error)
}

func (s packetHandlerStub) HandleChat(ctx context.Context, user string, pkt protocol.Packet) (protocol.Packet, error) {
	return s.chat(ctx, user, pkt)
}

func (s packetHandlerStub) PullOffline(ctx context.Context, user string, after uint64) ([]protocol.Packet, error) {
	return s.pull(ctx, user, after)
}

type pipeUpgradeWriter struct {
	*httptest.ResponseRecorder
	conn   net.Conn
	reader *bufio.Reader
}

func (w pipeUpgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, bufio.NewReadWriter(w.reader, bufio.NewWriter(w.conn)), nil
}

// dialGateway feeds the actual HTTP upgrade and WebSocket frames through an in-memory connection.
func dialGateway(t *testing.T, handler http.Handler, query url.Values, headers ...http.Header) *websocket.Conn {
	t.Helper()
	client, server := net.Pipe()
	if err := client.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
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
		handler.ServeHTTP(pipeUpgradeWriter{httptest.NewRecorder(), server, reader}, req)
	}()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("WebSocket handler did not exit")
		}
	})
	dialer := websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
		NetDialContext:   func(context.Context, string, string) (net.Conn, error) { return client, nil },
	}
	var header http.Header
	if len(headers) != 0 {
		header = headers[0]
	}
	conn, _, err := dialer.Dial("ws://gateway.test/ws?"+query.Encode(), header)
	if err != nil {
		t.Fatalf("upgrade failed: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := client.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func signedUID(secret, uid string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(uid))
	return hex.EncodeToString(mac.Sum(nil))
}

func TestServerWebSocketAuthentication(t *testing.T) {
	const secret = "gateway-test-secret"
	const uid = "alice + 用户"
	now := time.Now()
	ts := strconv.FormatInt(now.Unix(), 10)
	expired := strconv.FormatInt(now.Add(-2*time.Minute).Unix(), 10)
	future := strconv.FormatInt(now.Add(2*time.Minute).Unix(), 10)
	valid := signedUID(secret, uid+":"+ts)
	for _, tc := range []struct {
		name, secret, uid, ts, signature string
		dev, allowed                     bool
	}{
		{name: "closed by default", uid: uid},
		{name: "development opt in", uid: uid, dev: true, allowed: true},
		{name: "development mode requires uid", dev: true},
		{name: "ticket signed for exact uid", secret: secret, uid: uid, ts: ts, signature: valid, allowed: true},
		{name: "uppercase hex", secret: secret, uid: uid, ts: ts, signature: strings.ToUpper(valid), allowed: true},
		{name: "development flag does not bypass configured secret", secret: secret, uid: uid, dev: true},
		{name: "missing signature", secret: secret, uid: uid, ts: ts},
		{name: "legacy signature", secret: secret, uid: uid, signature: signedUID(secret, uid)},
		{name: "timestamp required", secret: secret, uid: uid, signature: valid},
		{name: "expired", secret: secret, uid: uid, ts: expired, signature: signedUID(secret, uid+":"+expired)},
		{name: "too far in future", secret: secret, uid: uid, ts: future, signature: signedUID(secret, uid+":"+future)},
		{name: "malformed timestamp", secret: secret, uid: uid, ts: "invalid", signature: signedUID(secret, uid+":invalid")},
		{name: "tampered timestamp", secret: secret, uid: uid, ts: strconv.FormatInt(now.Unix()+1, 10), signature: valid},
		{name: "wrong key", secret: secret, uid: uid, ts: ts, signature: signedUID("other-key", uid+":"+ts)},
		{name: "different uid", secret: secret, uid: uid + " ", ts: ts, signature: valid},
		{name: "malformed hex", secret: secret, uid: uid, ts: ts, signature: "not hex"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hub := NewHub("gw-auth", nil)
			s := NewServer("gw-auth", hub, nil, 4)
			cfg := config.Load()
			cfg.AuthSecret, cfg.AllowInsecureDevAuth, cfg.AuthTokenTTL = tc.secret, tc.dev, time.Minute
			s.ConfigureWebSocket(cfg)
			query := url.Values{"uid": {tc.uid}, "ts": {tc.ts}, "sig": {tc.signature}}
			if tc.allowed {
				assertPong(t, dialGateway(t, s.Handler(), query))
				if hub.OnlineCount() != 1 {
					t.Fatal("accepted connection was not registered")
				}
				return
			}
			if rec := serveHandshake(s, query, ""); rec.Code != http.StatusUnauthorized || hub.OnlineCount() != 0 {
				t.Fatalf("rejected handshake status=%d, online=%d", rec.Code, hub.OnlineCount())
			}
		})
	}
}

func TestServerWebSocketOrigins(t *testing.T) {
	for _, tc := range []struct {
		name, origin string
		allowlist    []string
		allowed      bool
	}{
		{name: "non browser", allowed: true},
		{name: "same origin", origin: "http://gateway.test:80", allowed: true},
		{name: "different scheme", origin: "https://gateway.test"},
		{name: "different port", origin: "http://gateway.test:8080"},
		{name: "foreign origin", origin: "http://site.example"},
		{name: "opaque origin", origin: "null"},
		{name: "malformed origin", origin: "http://gateway.test/path"},
		{name: "loopback cannot reach remote host by default", origin: "http://localhost"},
		{name: "explicit allowlist", origin: "https://site.example", allowlist: []string{"https://site.example:443"}, allowed: true},
		{name: "allowlist overrides same origin", origin: "http://gateway.test", allowlist: []string{"https://site.example"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewServer("local", NewHub("local", nil), nil, 4)
			cfg := config.Load()
			cfg.AuthSecret = "test-key"
			cfg.AllowedOrigins = tc.allowlist
			s.ConfigureWebSocket(cfg)
			query := testTicket()
			if tc.allowed {
				headers := make(http.Header)
				if tc.origin != "" {
					headers.Set("Origin", tc.origin)
				}
				assertPong(t, dialGateway(t, s.Handler(), query, headers))
				return
			}
			if rec := serveHandshake(s, query, tc.origin); rec.Code != http.StatusForbidden {
				t.Fatalf("handshake status = %d, want 403", rec.Code)
			}
		})
	}
}

func testTicket() url.Values {
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	return url.Values{"uid": {"alice"}, "ts": {ts}, "sig": {signedUID("test-key", "alice:"+ts)}}
}

func configureTestDevAuth(s *Server) {
	cfg := config.Load()
	cfg.AuthSecret = ""
	cfg.AllowedOrigins = nil
	cfg.AllowInsecureDevAuth = true
	s.ConfigureWebSocket(cfg)
}

func TestServerHealthzReflectsOnlineCount(t *testing.T) {
	hub := NewHub("health-node", nil)
	server := NewServer("health-node", hub, nil, 4)
	check := func(wantOnline int) {
		t.Helper()
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		var body struct {
			Status string `json:"status"`
			NodeID string `json:"node_id"`
			Online *int   `json:"online"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != http.StatusOK ||
			body.Status != "ok" || body.NodeID != "health-node" || body.Online == nil || *body.Online != wantOnline {
			t.Fatalf("healthz status=%d body=%s decode error=%v; want node health-node with %d online", rec.Code, rec.Body, err, wantOnline)
		}
	}
	check(0)
	client := NewClient("alice", nil, hub, nil, 1)
	t.Cleanup(func() { hub.Unregister(t.Context(), client) })
	if err := hub.Register(t.Context(), client); err != nil {
		t.Fatal(err)
	}
	check(1)
	hub.Unregister(t.Context(), client)
	check(0)
}

func TestServerWebSocketChatAndOfflineSync(t *testing.T) {
	refreshes := make(chan [2]string, 1)
	hub := NewHub("gw-1", sessionStub{
		bind: func(context.Context, string, string, string) (string, error) {
			return "", errors.New("session store unavailable")
		},
		refresh: func(_ context.Context, user, node, _ string) error {
			refreshes <- [2]string{user, node}
			return nil
		},
	})
	chat := protocol.Packet{Type: protocol.TypeChat, MsgID: "m1", To: "bob", Content: "hello"}
	delivery := protocol.Packet{Type: protocol.TypeChat, MsgID: "m1", Seq: 41, From: "alice", To: "bob", Content: "hello"}
	ack := protocol.Packet{Type: protocol.TypeAck, MsgID: "m1", Seq: 41}
	history := []protocol.Packet{
		{Type: protocol.TypeChat, MsgID: "m2", Seq: 42, From: "alice", To: "bob", Content: "while away"},
		{Type: protocol.TypeChat, MsgID: "m3", Seq: 43, From: "charlie", To: "bob", GroupID: "team", Content: "welcome"},
	}
	stub := packetHandlerStub{
		chat: func(_ context.Context, user string, got protocol.Packet) (protocol.Packet, error) {
			if user != "alice" || got != chat {
				t.Errorf("HandleChat(%q, %+v), want alice and %+v", user, got, chat)
			}
			if !hub.SendToLocalUser(got.To, delivery) {
				return protocol.Packet{}, errors.New("recipient queue unavailable")
			}
			return ack, nil
		},
		pull: func(_ context.Context, user string, after uint64) ([]protocol.Packet, error) {
			if user != "bob" || after != 41 {
				t.Errorf("PullOffline(%q, %d), want (bob, 41)", user, after)
			}
			return history, nil
		},
	}
	server := NewServer("gw-1", hub, stub, 4)
	configureTestDevAuth(server)
	alice := dialGateway(t, server.Handler(), url.Values{"uid": {"alice"}})
	bob := dialGateway(t, server.Handler(), url.Values{"uid": {"bob"}})
	assertPong(t, bob)
	select {
	case got := <-refreshes:
		if got != [2]string{"bob", "gw-1"} {
			t.Fatalf("session refresh = %v, want [bob gw-1]", got)
		}
	default:
		t.Fatal("ping did not refresh the session")
	}

	writePacket(t, alice, chat)
	assertSocketPacket(t, alice, ack)
	assertSocketPacket(t, bob, delivery)
	writePacket(t, bob, protocol.Packet{Type: protocol.TypeSync, LastSeq: 41})
	for _, pkt := range history {
		pkt.History = true
		assertSocketPacket(t, bob, pkt)
	}
}

func TestServerWebSocketPacketErrors(t *testing.T) {
	stub := packetHandlerStub{
		chat: func(_ context.Context, _ string, pkt protocol.Packet) (protocol.Packet, error) {
			if pkt.MsgID == "conflict" {
				return protocol.Packet{}, fmt.Errorf("persistence: %w", message.ErrMessageIDConflict)
			}
			return protocol.Packet{}, errors.New("db.internal:3306 message payload")
		},
		pull: func(context.Context, string, uint64) ([]protocol.Packet, error) {
			return nil, errors.New("sql: private table name")
		},
	}
	server := NewServer("gw-1", NewHub("gw-1", nil), stub, 4)
	configureTestDevAuth(server)
	conn := dialGateway(t, server.Handler(), url.Values{"uid": {"alice"}})
	expect := func(want protocol.Packet) {
		t.Helper()
		if got := readPacket(t, conn); got != want {
			t.Errorf("received %+v, want %+v", got, want)
		}
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":`)); err != nil {
		t.Fatal(err)
	}
	expect(protocol.Packet{Type: protocol.TypeError, Error: "invalid_packet"})
	writePacket(t, conn, protocol.Packet{Type: "unknown"})
	expect(protocol.Packet{Type: protocol.TypeError, Error: "unsupported_packet_type"})
	writePacket(t, conn, protocol.Packet{Type: protocol.TypeChat, MsgID: "m1"})
	expect(protocol.Packet{Type: protocol.TypeError, MsgID: "m1", Error: "chat_failed"})
	writePacket(t, conn, protocol.Packet{Type: protocol.TypeChat, MsgID: "conflict"})
	expect(protocol.Packet{Type: protocol.TypeError, MsgID: "conflict", Error: "message_conflict"})
	writePacket(t, conn, protocol.Packet{Type: protocol.TypeSync})
	expect(protocol.Packet{Type: protocol.TypeError, Error: "sync_failed"})
	assertPong(t, conn)
}

func writePacket(t *testing.T, conn *websocket.Conn, pkt protocol.Packet) {
	t.Helper()
	if err := conn.WriteJSON(pkt); err != nil {
		t.Fatalf("write %+v: %v", pkt, err)
	}
}

func readPacket(t *testing.T, conn *websocket.Conn) protocol.Packet {
	t.Helper()
	var pkt protocol.Packet
	if err := conn.ReadJSON(&pkt); err != nil {
		t.Fatalf("read WebSocket packet: %v", err)
	}
	return pkt
}

func assertPong(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	writePacket(t, conn, protocol.Packet{Type: protocol.TypePing})
	got := readPacket(t, conn)
	if got.Type != protocol.TypePong || got.Timestamp <= 0 {
		t.Fatalf("pong = %+v, want pong with a timestamp", got)
	}
}

func assertSocketPacket(t *testing.T, conn *websocket.Conn, want protocol.Packet) {
	t.Helper()
	if got := readPacket(t, conn); got != want {
		t.Fatalf("received %+v, want %+v", got, want)
	}
}

func serveHandshake(s *Server, query url.Values, origin string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://gateway.test/ws?"+query.Encode(), nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	s.Handler().ServeHTTP(rec, req)
	return rec
}

func TestHubCloseAllClosesWebSocketAndRejectsNewClients(t *testing.T) {
	cleanupEntered := make(chan struct{})
	releaseCleanup := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCleanup) }) }
	defer release()
	hub := NewHub("local", sessionStub{unbind: func(ctx context.Context, _, _, _ string) error {
		close(cleanupEntered)
		select {
		case <-releaseCleanup:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}})
	s := NewServer("local", hub, nil, 4)
	cfg := config.Load()
	cfg.AuthSecret = "test-key"
	cfg.AllowedOrigins = nil
	s.ConfigureWebSocket(cfg)
	query := testTicket()
	conn := dialGateway(t, s.Handler(), query)
	assertPong(t, conn)
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- hub.CloseAll(ctx) }()
	select {
	case <-cleanupEntered:
	case <-ctx.Done():
		t.Fatal("shutdown did not start session cleanup")
	}
	if err := <-result; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CloseAll returned %v before session cleanup finished", err)
	}

	if _, _, err := conn.ReadMessage(); err == nil || hub.OnlineCount() != 0 {
		t.Fatalf("closed socket read error = %v, online count = %d", err, hub.OnlineCount())
	}
	if rec := serveHandshake(s, query, ""); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("handshake status during shutdown = %d, want 503", rec.Code)
	}
	release()
	ctx, cancel = context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := hub.CloseAll(ctx); err != nil {
		t.Fatal(err)
	}
}
