package protocol

// PacketType defines the application-level WebSocket frame types.
type PacketType string

const (
	TypeAuth  PacketType = "auth"  // Client -> Server: authenticate & bind userID
	TypeChat  PacketType = "chat"  // Bidirectional: single/group chat message
	TypeAck   PacketType = "ack"   // Server -> Client: server received & persisted message
	TypeSync  PacketType = "sync"  // Client -> Server: pull offline messages after LastSeq
	TypeKick  PacketType = "kick"  // Server -> Client: kicked due to duplicate login
	TypePing  PacketType = "ping"  // Application-level heartbeat
	TypePong  PacketType = "pong"  // Application-level heartbeat response
	TypeError PacketType = "error" // Server -> Client: protocol or delivery error
)

// Packet is the unified JSON envelope exchanged over WebSocket.
type Packet struct {
	Type      PacketType `json:"type"`
	MsgID     string     `json:"msg_id,omitempty"`    // Unique client/server message ID for idempotency
	Seq       uint64     `json:"seq,omitempty"`       // Server-assigned monotonic DB ID for offline sync
	From      string     `json:"from,omitempty"`      // Sender user ID
	To        string     `json:"to,omitempty"`        // Target user ID (single chat)
	GroupID   string     `json:"group_id,omitempty"`  // Target group ID
	Content   string     `json:"content,omitempty"`   // Message body
	History   bool       `json:"history,omitempty"`   // Marks a chat frame returned by offline sync
	LastSeq   uint64     `json:"last_seq,omitempty"`  // Used by TypeSync to pull offline messages
	Timestamp int64      `json:"timestamp,omitempty"` // Unix milliseconds
	Error     string     `json:"error,omitempty"`     // Error description when Type == TypeError
}
