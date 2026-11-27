package message

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"go-im/internal/metrics"
	"go-im/internal/protocol"

	"github.com/redis/go-redis/v9"
)

const streamKeyPrefix = "im:stream:gw:"

// ErrRecipientOffline indicates that the persisted message should be left for offline sync.
var ErrRecipientOffline = errors.New("recipient offline")

// StreamTransport abstracts cross-gateway reliable message delivery via Redis Stream.
// Each gateway instance owns its own stream: im:stream:gw:{nodeID}.
type StreamTransport interface {
	// PublishToGateway enqueues a packet into targetNodeID's Redis Stream (XADD).
	PublishToGateway(ctx context.Context, targetNodeID string, pkt protocol.Packet) error

	// StartConsumer runs the consumer group loop for this gateway's stream.
	// The callback returns nil when the packet is accepted into the local send queue.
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

func (t *RedisStreamTransport) StartConsumer(ctx context.Context, nodeID string, onMessage func(context.Context, protocol.Packet) error) error {
	const (
		group         = "gw-group"
		batchSize     = 32
		retryInterval = 5 * time.Second
		maxRetries    = 3
	)
	key := StreamKeyForNode(nodeID)
	if err := t.rdb.XGroupCreateMkStream(ctx, key, group, "0").Err(); err != nil && !redis.HasErrorPrefix(err, "BUSYGROUP") {
		return fmt.Errorf("create consumer group for %s: %w", key, err)
	}

	go func() {
		ticker := time.NewTicker(retryInterval)
		defer ticker.Stop()
		retries := make(map[string]int)
		process := func(entry redis.XMessage, retry bool) {
			if retry {
				metrics.StreamConsumeTotal.WithLabelValues("retry").Inc()
			}
			status := "ack"
			var pkt protocol.Packet
			payload, _ := entry.Values["payload"].(string)
			if err := json.Unmarshal([]byte(payload), &pkt); err != nil {
				status = "invalid"
				log.Printf("[stream] discard invalid payload stream=%s id=%s: %v", key, entry.ID, err)
			} else if err := onMessage(ctx, pkt); err != nil {
				if ctx.Err() != nil {
					return
				}
				if retry {
					retries[entry.ID]++
				}
				if !errors.Is(err, ErrRecipientOffline) && retries[entry.ID] < maxRetries {
					return
				}
				status = "degraded"
				log.Printf("[stream] defer to offline sync stream=%s id=%s: %v", key, entry.ID, err)
			}
			if err := t.rdb.XAck(ctx, key, group, entry.ID).Err(); err != nil {
				log.Printf("[stream] ack stream=%s id=%s: %v", key, entry.ID, err)
				return
			}
			delete(retries, entry.ID)
			metrics.StreamConsumeTotal.WithLabelValues(status).Inc()
		}

		readID, claimID := "0", "0-0"
		for ctx.Err() == nil {
			// Serialize delivery and claims so a slow callback cannot race a retry.
			select {
			case <-ticker.C:
				entries, next, deleted, err := t.rdb.XAutoClaimWithDeleted(ctx, &redis.XAutoClaimArgs{
					Stream: key, Group: group, Consumer: nodeID,
					MinIdle: retryInterval, Start: claimID, Count: batchSize,
				}).Result()
				if err != nil {
					log.Printf("[stream] claim pending stream=%s: %v", key, err)
					break
				}
				claimID = next
				for _, id := range deleted {
					delete(retries, id)
				}
				for _, entry := range entries {
					process(entry, true)
				}
			default:
			}

			block := -time.Second
			if readID == ">" {
				block = 2 * time.Second
			}
			streams, err := t.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group: group, Consumer: nodeID, Streams: []string{key, readID},
				Count: batchSize, Block: block,
			}).Result()
			if err != nil && !errors.Is(err, redis.Nil) {
				if ctx.Err() == nil {
					log.Printf("[stream] read stream=%s: %v", key, err)
					select {
					case <-ctx.Done():
					case <-time.After(time.Second):
					}
				}
				continue
			}

			recovering := readID != ">"
			empty := true
			for _, stream := range streams {
				for _, entry := range stream.Messages {
					empty = false
					process(entry, recovering)
					if recovering {
						readID = entry.ID
					}
				}
			}
			if empty {
				readID = ">"
			}
		}
	}()
	return nil
}
