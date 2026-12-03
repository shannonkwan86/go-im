package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"sync"
	"time"

	"go-im/config"
	"go-im/internal/message"
	"go-im/internal/metrics"
	"go-im/internal/protocol"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = 25 * time.Second
	maxMessageSize = 64 * 1024 // 64KB
)

// PacketHandler decouples gateway transport from message business logic.
type PacketHandler interface {
	HandleChat(ctx context.Context, fromUserID string, pkt protocol.Packet) (protocol.Packet, error)
	PullOffline(ctx context.Context, userID string, lastSeq uint64) ([]protocol.Packet, error)
}

// Client represents a single authenticated WebSocket connection.
// A single writePump goroutine handles outbound packets,
// eliminating concurrent write races and preserving strict FIFO message ordering.
type Client struct {
	UserID           string
	connID           string
	operationTimeout time.Duration
	pingPeriod       time.Duration
	unregistering    bool // guarded by the hub mutex
	conn             *websocket.Conn
	hub              *Hub
	handler          PacketHandler

	sendCh    chan []byte
	kickCh    chan protocol.Packet
	done      chan struct{}
	closeOnce sync.Once
}

func NewClient(userID string, conn *websocket.Conn, hub *Hub, handler PacketHandler, sendBufSize int) *Client {
	if sendBufSize <= 0 {
		sendBufSize = 256
	}
	return &Client{
		UserID:           userID,
		connID:           uuid.NewString(),
		operationTimeout: config.DefaultOperationTimeout,
		pingPeriod:       pingPeriod,
		conn:             conn,
		hub:              hub,
		handler:          handler,
		sendCh:           make(chan []byte, sendBufSize),
		kickCh:           make(chan protocol.Packet, 1),
		done:             make(chan struct{}),
	}
}

func (c *Client) kick(reason string) {
	select {
	case c.kickCh <- protocol.Packet{Type: protocol.TypeKick, Error: reason, Timestamp: time.Now().UnixMilli()}:
	default:
	}
}

// Enqueue serializes pkt and pushes it onto the client's send queue without blocking.
// Returns false if the connection is already closed or the send queue is full.
func (c *Client) Enqueue(pkt protocol.Packet) bool {
	data, err := json.Marshal(pkt)
	if err != nil {
		log.Printf("[gateway] marshal packet failed for user=%s: %v", c.UserID, err)
		return false
	}

	select {
	case <-c.done:
		return false
	default:
	}

	select {
	case c.sendCh <- data:
		return true
	case <-c.done:
		return false
	default:
		// Backpressure: drop frame rather than blocking caller goroutines.
		metrics.SendQueueDroppedTotal.Inc()
		log.Printf("[gateway] send queue full, dropping message for user=%s msg_id=%s", c.UserID, pkt.MsgID)
		return false
	}
}

// Close safely terminates the client connection once.
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		close(c.done)
		if c.conn != nil {
			_ = c.conn.Close()
		}
	})
}

// Start launches the single-writer goroutine and blocks on the reader loop.
func (c *Client) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		defer cancel()
		c.writePump()
	}()
	defer func() {
		c.Close()
		<-writerDone
		cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), c.operationTimeout)
		defer cancelCleanup()
		c.hub.Unregister(cleanupCtx, c)
	}()
	c.readPump(ctx)
}

// writePump is the ONLY goroutine allowed to write to c.conn.
func (c *Client) writePump() {
	ticker := time.NewTicker(c.pingPeriod)
	defer func() {
		ticker.Stop()
		c.Close()
	}()

	for {
		select {
		case <-c.done:
			return
		case pkt := <-c.kickCh:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			_ = c.conn.WriteJSON(pkt)
			return
		case msg := <-c.sendCh:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				log.Printf("[gateway] write error user=%s: %v", c.UserID, err)
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// readPump reads incoming JSON frames from the WebSocket and dispatches them.
func (c *Client) readPump(ctx context.Context) {
	c.conn.SetReadLimit(maxMessageSize)
	_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
		renewCtx, cancel := context.WithTimeout(ctx, c.operationTimeout)
		defer cancel()
		c.hub.RefreshSession(renewCtx, c)
		return nil
	})

	for {
		_, payload, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("[gateway] unexpected close user=%s: %v", c.UserID, err)
			}
			return
		}

		var pkt protocol.Packet
		if err := json.Unmarshal(payload, &pkt); err != nil {
			c.Enqueue(protocol.Packet{
				Type:  protocol.TypeError,
				Error: "invalid_packet",
			})
			continue
		}

		c.handlePacket(ctx, pkt)
	}
}

func (c *Client) handlePacket(ctx context.Context, pkt protocol.Packet) {
	ctx, cancel := context.WithTimeout(ctx, c.operationTimeout)
	defer cancel()
	switch pkt.Type {
	case protocol.TypePing:
		c.hub.RefreshSession(ctx, c)
		c.Enqueue(protocol.Packet{
			Type:      protocol.TypePong,
			Timestamp: time.Now().UnixMilli(),
		})

	case protocol.TypeChat:
		ack, err := c.handler.HandleChat(ctx, c.UserID, pkt)
		if err != nil {
			code := "chat_failed"
			if errors.Is(err, message.ErrMessageIDConflict) {
				code = "message_conflict"
			}
			c.Enqueue(protocol.Packet{
				Type:  protocol.TypeError,
				MsgID: pkt.MsgID,
				Error: code,
			})
			return
		}
		c.Enqueue(ack)

	case protocol.TypeSync:
		msgs, err := c.handler.PullOffline(ctx, c.UserID, pkt.LastSeq)
		if err != nil {
			c.Enqueue(protocol.Packet{
				Type:  protocol.TypeError,
				Error: "sync_failed",
			})
			return
		}
		for _, m := range msgs {
			m.History = true
			if !c.Enqueue(m) {
				break
			}
		}

	default:
		c.Enqueue(protocol.Packet{
			Type:  protocol.TypeError,
			Error: "unsupported_packet_type",
		})
	}
}
