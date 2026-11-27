package gateway

import (
	"context"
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

	mu      sync.RWMutex
	clients map[string]*Client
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
	}
}

// Register binds a client to this gateway, kicking any existing local session for the same user.
func (h *Hub) Register(ctx context.Context, client *Client) error {
	var oldClient *Client

	h.mu.Lock()
	if existing, ok := h.clients[client.UserID]; ok {
		oldClient = existing
	}
	h.clients[client.UserID] = client
	h.mu.Unlock()

	// Kick duplicate local login cleanly.
	if oldClient != nil {
		oldClient.kick("logged in from another connection")
		log.Printf("[gateway] kicked duplicate local login for user=%s", client.UserID)
	} else {
		metrics.ActiveConnections.Inc()
	}

	if h.sessions != nil {
		prevNode, err := h.sessions.Bind(ctx, client.UserID, h.nodeID)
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

// Unregister cleans up the local map and Redis session ONLY if client is still the active connection.
func (h *Hub) Unregister(ctx context.Context, client *Client) {
	removed := false

	h.mu.Lock()
	if cur, ok := h.clients[client.UserID]; ok && cur == client {
		delete(h.clients, client.UserID)
		removed = true
	}
	h.mu.Unlock()

	if !removed {
		return
	}

	metrics.ActiveConnections.Dec()
	if h.sessions != nil {
		if err := h.sessions.Unbind(ctx, client.UserID, h.nodeID); err != nil {
			log.Printf("[gateway] unbind session failed user=%s: %v", client.UserID, err)
		}
	}
	log.Printf("[gateway] user=%s disconnected from node=%s", client.UserID, h.nodeID)
}

// RefreshSession extends the user's Redis session TTL upon heartbeat.
func (h *Hub) RefreshSession(ctx context.Context, userID string) {
	if h.sessions == nil {
		return
	}
	if err := h.sessions.Refresh(ctx, userID, h.nodeID); err != nil {
		log.Printf("[gateway] refresh session failed user=%s: %v", userID, err)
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
