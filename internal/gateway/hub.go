package gateway

import (
	"context"
	"errors"
	"hash/maphash"
	"log"
	"sync"

	"go-im/internal/metrics"
	"go-im/internal/protocol"
	"go-im/internal/session"
)

// Hub manages all active WebSocket connections hosted on this gateway instance.
type Hub struct {
	nodeID          string
	sessions        session.Manager
	onCrossNodeKick func(context.Context, string, string) error

	mu         sync.RWMutex
	clients    map[string]*Client
	active     map[*Client]struct{}
	closing    bool
	handshakes int
	drained    chan struct{}

	// Serialize binds for the same user without holding the client-map lock
	// during network calls.
	bindSeed  maphash.Seed
	bindLocks [64]sync.Mutex
}

// SetCrossNodeKickHandler configures cross-node kicks before the hub starts serving.
func (h *Hub) SetCrossNodeKickHandler(handler func(context.Context, string, string) error) {
	h.onCrossNodeKick = handler
}

func NewHub(nodeID string, sessions session.Manager) *Hub {
	return &Hub{
		nodeID:   nodeID,
		sessions: sessions,
		clients:  make(map[string]*Client),
		active:   make(map[*Client]struct{}),
		drained:  make(chan struct{}),
		bindSeed: maphash.MakeSeed(),
	}
}

var errHubClosing = errors.New("gateway shutting down")

// Register binds a client to this gateway, kicking any existing local session for the same user.
func (h *Hub) Register(ctx context.Context, client *Client) error {
	// 哈希 UserID 取出分段锁，同一个用户两次连接串行执行
	lock := &h.bindLocks[maphash.String(h.bindSeed, client.UserID)%uint64(len(h.bindLocks))]
	lock.Lock()
	defer lock.Unlock()

	var oldClient *Client
	h.mu.Lock()
	if h.closing {
		h.mu.Unlock()
		return errHubClosing
	}
	h.active[client] = struct{}{}
	if existing, ok := h.clients[client.UserID]; ok {
		oldClient = existing
	}
	h.clients[client.UserID] = client
	if oldClient == nil {
		metrics.ActiveConnections.Inc()
	}
	h.mu.Unlock()

	// Kick duplicate local login cleanly.
	if oldClient != nil {
		oldClient.kick("logged in from another connection")
		log.Printf("[gateway] kicked duplicate local login for user=%s", client.UserID)
	}

	if h.sessions != nil {
		ctx, cancel := context.WithTimeout(ctx, client.operationTimeout)
		defer cancel()
		prevNode, err := h.sessions.Bind(ctx, client.UserID, h.nodeID, client.connID)
		if err != nil {
			log.Printf("[gateway] bind session failed user=%s: %v", client.UserID, err)
			return err
		}
		if prevNode != "" && prevNode != h.nodeID && h.onCrossNodeKick != nil {
			if err := h.onCrossNodeKick(ctx, prevNode, client.UserID); err != nil {
				log.Printf("[gateway] publish kick user=%s node=%s: %v", client.UserID, prevNode, err)
			}
		}
	}

	log.Printf("[gateway] user=%s connected on node=%s", client.UserID, h.nodeID)
	return nil
}

func (h *Hub) KickLocalUser(userID string) bool {
	h.mu.RLock()
	client := h.clients[userID]
	h.mu.RUnlock()
	if client == nil {
		return false
	}
	client.kick("logged in from another gateway")
	return true
}

// Unregister cleans up the local connection and its Redis ownership.
func (h *Hub) Unregister(ctx context.Context, client *Client) {
	h.mu.Lock()
	if _, tracked := h.active[client]; !tracked || client.unregistering {
		h.mu.Unlock()
		return
	}
	client.unregistering = true
	if h.clients[client.UserID] == client {
		delete(h.clients, client.UserID)
		metrics.ActiveConnections.Dec()
	}
	h.mu.Unlock()

	if h.sessions != nil {
		if err := h.sessions.Unbind(ctx, client.UserID, h.nodeID, client.connID); err != nil {
			log.Printf("[gateway] unbind session failed user=%s: %v", client.UserID, err)
		}
	}
	log.Printf("[gateway] user=%s disconnected from node=%s", client.UserID, h.nodeID)

	h.mu.Lock()
	delete(h.active, client)
	h.signalDrained()
	h.mu.Unlock()
}

func (h *Hub) beginHandshake() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closing {
		return false
	}
	h.handshakes++
	return true
}

func (h *Hub) endHandshake() {
	h.mu.Lock()
	h.handshakes--
	h.signalDrained()
	h.mu.Unlock()
}

// signalDrained is called under mu when shutdown starts or tracked work finishes.
func (h *Hub) signalDrained() {
	if h.closing && len(h.active) == 0 && h.handshakes == 0 {
		close(h.drained)
	}
}

// CloseAll stops registration, closes all tracked sockets, and waits for cleanup.
func (h *Hub) CloseAll(ctx context.Context) error {
	h.mu.Lock()
	var clients []*Client
	if !h.closing {
		h.closing = true
		h.signalDrained()
		for client := range h.active {
			clients = append(clients, client)
		}
	}
	h.mu.Unlock()

	for _, client := range clients {
		client.Close()
	}
	select {
	case <-h.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RefreshSession extends the Redis TTL for this connection only.
func (h *Hub) RefreshSession(ctx context.Context, client *Client) {
	if h.sessions == nil {
		return
	}
	if err := h.sessions.Refresh(ctx, client.UserID, h.nodeID, client.connID); err != nil {
		log.Printf("[gateway] refresh session failed user=%s: %v", client.UserID, err)
	}
}

// SendToLocalUser implements message.LocalDeliverer.
func (h *Hub) SendToLocalUser(userID string, pkt protocol.Packet) bool {
	_, queued := h.QueueLocalPacket(userID, pkt)
	return queued
}

// QueueLocalPacket reports whether a local connection exists and accepted the packet.
func (h *Hub) QueueLocalPacket(userID string, pkt protocol.Packet) (online, queued bool) {
	h.mu.RLock()
	client, ok := h.clients[userID]
	h.mu.RUnlock()

	if !ok {
		return false, false
	}
	return true, client.Enqueue(pkt)
}

// OnlineCount returns the number of locally connected users.
func (h *Hub) OnlineCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}
