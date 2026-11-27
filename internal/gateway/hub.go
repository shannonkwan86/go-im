package gateway

import (
	"context"
	"log"
	"sync"
	"time"

	"go-im/internal/metrics"
	"go-im/internal/protocol"
	"go-im/internal/session"
)

// Hub manages all active WebSocket connections hosted on this gateway instance.
type Hub struct {
	nodeID   string
	sessions session.Manager

	mu      sync.RWMutex
	clients map[string]*Client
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
		oldClient.Enqueue(protocol.Packet{
			Type:      protocol.TypeKick,
			Error:     "logged in from another connection",
			Timestamp: time.Now().UnixMilli(),
		})
		oldClient.Close()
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
		if prevNode != "" && prevNode != h.nodeID {
			// TODO(stream): send cross-node kick event via Redis Stream to prevNode.
			log.Printf("[gateway] user=%s moved from node=%s to node=%s", client.UserID, prevNode, h.nodeID)
		}
	}

	log.Printf("[gateway] user=%s connected on node=%s", client.UserID, h.nodeID)
	return nil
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
	h.mu.RLock()
	client, ok := h.clients[userID]
	h.mu.RUnlock()

	if !ok {
		return false
	}
	return client.Enqueue(pkt)
}

// OnlineCount returns the number of locally connected users.
func (h *Hub) OnlineCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}
