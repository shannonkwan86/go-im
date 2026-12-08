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

// PacketHandler 把网关传输层和消息业务逻辑解耦（由 message.Service 实现）。
type PacketHandler interface {
	HandleChat(ctx context.Context, fromUserID string, pkt protocol.Packet) (protocol.Packet, error)
	PullOffline(ctx context.Context, userID string, lastSeq uint64) ([]protocol.Packet, error)
}

// Client 表示一个已鉴权的 WebSocket 用户连接。
// 每个连接只启动一个写协程（writePump）负责往外发消息，
// 既避免多协程并发写 socket 竞争，又能保证消息严格按 FIFO 顺序发出。
type Client struct {
	UserID           string
	connID           string
	operationTimeout time.Duration
	pingPeriod       time.Duration
	unregistering    bool // 由 Hub 的互斥锁保护，防止重复注销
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

// Enqueue 把数据包序列化成 JSON，非阻塞地放进发送队列 sendCh。
// 如果连接已关闭，或者发送队列已满，返回 false。
func (c *Client) Enqueue(pkt protocol.Packet) bool {
	data, err := json.Marshal(pkt)
	if err != nil {
		log.Printf("[gateway] marshal packet failed for user=%s: %v", c.UserID, err)
		return false
	}

	// 先检查连接是否已经关闭，避免下面 select 随机选中 sendCh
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
		// 背压保护：队列满时直接丢弃，不阻塞上游调用协程（用户重连后可通过 sync 补拉）
		metrics.SendQueueDroppedTotal.Inc()
		log.Printf("[gateway] send queue full, dropping message for user=%s msg_id=%s", c.UserID, pkt.MsgID)
		return false
	}
}

// Close 安全关闭连接（用 sync.Once 保证只执行一次，防止重复 close channel 触发 panic）。
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		close(c.done)
		if c.conn != nil {
			_ = c.conn.Close()
		}
	})
}

// Start 启动唯一的写协程（writePump），并在当前协程中阻塞运行读循环（readPump）。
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
		<-writerDone // 等待写协程完全退出，防止 goroutine 泄漏
		// 剥离外部已取消的 ctx，确保注销 Redis 会话的清理逻辑能正常执行完
		cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), c.operationTimeout)
		defer cancelCleanup()
		c.hub.Unregister(cleanupCtx, c)
	}()
	c.readPump(ctx)
}

// writePump 是唯一允许往 c.conn 写数据的协程。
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

// readPump 循环读取客户端发来的 WebSocket JSON 帧，并交给 handlePacket 分发处理。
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

	for { // 死循环，持续监听客户端发来的下一条 WebSocket 消息
		_, payload, err := c.conn.ReadMessage() // 阻塞读消息；返回 (消息类型, 原始字节, 错误)，_ 丢弃第 1 个返回值
		if err != nil {                         // 读失败（客户端关闭、断网或 60 秒心跳超时）
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) { // 仅对异常关闭打日志
				log.Printf("[gateway] unexpected close user=%s: %v", c.UserID, err)
			}
			return // 退出 readPump，触发 Start() 的 defer 关连接、等写协程退出并注销会话
		}

		var pkt protocol.Packet                               // 声明空的 Packet 结构体用于承接反序列化结果
		if err := json.Unmarshal(payload, &pkt); err != nil { // 解析 JSON 填进 pkt（传指针 &pkt 才能写入字段）
			c.Enqueue(protocol.Packet{ // JSON 格式错误时回发错误包，不踢掉连接
				Type:  protocol.TypeError,
				Error: "invalid_packet",
			})
			continue // 跳过当前坏包，继续读下一条合法消息
		}

		c.handlePacket(ctx, pkt) // 解析成功，交给 handlePacket 按类型分发处理
	}
}

func (c *Client) handlePacket(ctx context.Context, pkt protocol.Packet) {
	ctx, cancel := context.WithTimeout(ctx, c.operationTimeout) // 给本次消息处理设超时，防止 DB/Redis 卡死
	defer cancel()                                              // 函数返回时释放超时定时器资源
	switch pkt.Type {                                           // 按消息类型分流（Go 的 switch 每个 case 结束自动退出，无需 break）
	case protocol.TypePing: // 应用层心跳 ping
		c.hub.RefreshSession(ctx, c) // 刷新 Redis 中该用户的会话 TTL
		c.Enqueue(protocol.Packet{   // 回复 pong
			Type:      protocol.TypePong,
			Timestamp: time.Now().UnixMilli(),
		})

	case protocol.TypeChat: // 聊天消息：交棒给业务层（message.Service.HandleChat）
		ack, err := c.handler.HandleChat(ctx, c.UserID, pkt) // 强制传入服务端鉴权后的 c.UserID 作为发送者，防伪造 from
		if err != nil {                                      // 业务层校验或落库失败
			code := "chat_failed"                             // 默认错误码
			if errors.Is(err, message.ErrMessageIDConflict) { // 判断是否为同一 msg_id 内容冲突
				code = "message_conflict" // 细化错误码，便于客户端区分处理
			}
			c.Enqueue(protocol.Packet{ // 将错误包放入发送队列
				Type:  protocol.TypeError,
				MsgID: pkt.MsgID,
				Error: code,
			})
			return
		}
		c.Enqueue(ack) // 落库成功，将带递增序号 seq 的 ACK 放入发送队列回传给发送方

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
