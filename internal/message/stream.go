package message

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"go-im/internal/protocol"

	"github.com/redis/go-redis/v9"
)

const streamKeyPrefix = "im:stream:gw:"

// StreamTransport abstracts cross-gateway reliable message delivery via Redis Stream.
// Each gateway instance owns its own stream: im:stream:gw:{nodeID}.
type StreamTransport interface {
	// PublishToGateway enqueues a packet into targetNodeID's Redis Stream (XADD).
	PublishToGateway(ctx context.Context, targetNodeID string, pkt protocol.Packet) error

	// StartConsumer runs the consumer group loop for this gateway's stream.
	// TODO(stream): implement XGROUP CREATE + XREADGROUP + XACK + XPENDING/XAUTOCLAIM retry loop.
	StartConsumer(ctx context.Context, nodeID string, onMessage func(ctx context.Context, pkt protocol.Packet) error) error
}

// RedisStreamTransport is the Redis Stream implementation of StreamTransport.
type RedisStreamTransport struct {
	rdb *redis.Client
}

func NewRedisStreamTransport(rdb *redis.Client) *RedisStreamTransport {
	return &RedisStreamTransport{rdb: rdb}
}

func StreamKeyForNode(nodeID string) string {
	return streamKeyPrefix + nodeID
}

func (t *RedisStreamTransport) PublishToGateway(ctx context.Context, targetNodeID string, pkt protocol.Packet) error {
	payload, err := json.Marshal(pkt)
	if err != nil {
		return fmt.Errorf("marshal stream packet: %w", err)
	}
	return t.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: StreamKeyForNode(targetNodeID),
		MaxLen: 10000,
		Approx: true,
		Values: map[string]any{
			"payload": string(payload),
		},
	}).Err()
}

func (t *RedisStreamTransport) StartConsumer(ctx context.Context, nodeID string, _ func(ctx context.Context, pkt protocol.Packet) error) error {
	// TODO(stream): Step 2 implementation blueprint:
	// 1. Ensure consumer group exists: XGROUP CREATE im:stream:gw:{nodeID} gw-group 0 MKSTREAM (ignore BUSYGROUP).
	// 2. Main loop: XREADGROUP GROUP gw-group {consumerName} COUNT 32 BLOCK 2000 STREAMS {streamKey} >
	//    - Unmarshal payload -> call onMessage(ctx, pkt) -> on success call XACK.
	// 3. Pending recovery goroutine (ticker every 5s):
	//    - XPENDING / XAUTOCLAIM messages idle > 10s.
	//    - Retry delivery up to N times; if recipient is offline or max retries exceeded, XACK (already persisted in MySQL for offline pull).
	log.Printf("[stream] consumer placeholder started for stream=%s (TODO: implement XREADGROUP + ACK + Pending recovery)", StreamKeyForNode(nodeID))
	go func() {
		<-ctx.Done()
	}()
	return nil
}
