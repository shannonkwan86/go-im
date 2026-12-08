package registry

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const nodeKeyPrefix = "im:node:"

// RedisRegistry implements Registry using Redis keys with TTL leases.
// If a gateway node crashes, its key expires automatically, achieving fault-node eviction.
type RedisRegistry struct {
	rdb *redis.Client
	ttl time.Duration
}

func NewRedisRegistry(rdb *redis.Client, ttl time.Duration) *RedisRegistry {
	return &RedisRegistry{
		rdb: rdb,
		ttl: ttl,
	}
}

func (r *RedisRegistry) nodeKey(nodeID string) string {
	return nodeKeyPrefix + nodeID
}

// 注册或者续命
func (r *RedisRegistry) Register(ctx context.Context, nodeID, addr string) error {
	return r.rdb.Set(ctx, r.nodeKey(nodeID), addr, r.ttl).Err()
}

// 后台协程，调用上面的 Register 续命
func (r *RedisRegistry) StartHeartbeat(ctx context.Context, nodeID, addr string) <-chan struct{} {
	interval := r.ttl / 3
	if interval < time.Second {
		interval = time.Second
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := r.Register(ctx, nodeID, addr); err != nil {
					log.Printf("[registry] heartbeat renew failed for node=%s: %v", nodeID, err)
				}
			}
		}
	}()
	return done
}

func (r *RedisRegistry) Unregister(ctx context.Context, nodeID string) error {
	return r.rdb.Del(ctx, r.nodeKey(nodeID)).Err()
}

func (r *RedisRegistry) IsNodeAlive(ctx context.Context, nodeID string) (bool, error) {
	n, err := r.rdb.Exists(ctx, r.nodeKey(nodeID)).Result()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (r *RedisRegistry) ListNodes(ctx context.Context) ([]string, error) {
	var (
		cursor uint64
		nodes  []string
	)
	for {
		keys, next, err := r.rdb.Scan(ctx, cursor, nodeKeyPrefix+"*", 100).Result()
		if err != nil {
			return nil, fmt.Errorf("scan nodes: %w", err)
		}
		for _, k := range keys {
			nodes = append(nodes, strings.TrimPrefix(k, nodeKeyPrefix))
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return nodes, nil
}
