package session

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

const sessionKeyPrefix = "im:session:"

// casDeleteScript deletes the session key only if its value still matches expected nodeID.
var casDeleteScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)

var casRefreshScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)

// RedisManager stores userID -> gatewayNodeID mappings in Redis.
type RedisManager struct {
	rdb *redis.Client
	ttl time.Duration
}

func NewRedisManager(rdb *redis.Client, ttl time.Duration) *RedisManager {
	return &RedisManager{
		rdb: rdb,
		ttl: ttl,
	}
}

func (m *RedisManager) sessionKey(userID string) string {
	return sessionKeyPrefix + userID
}

func (m *RedisManager) Bind(ctx context.Context, userID, nodeID string) (string, error) {
	prev, err := m.rdb.SetArgs(ctx, m.sessionKey(userID), nodeID, redis.SetArgs{TTL: m.ttl, Get: true}).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return prev, err
}

func (m *RedisManager) Unbind(ctx context.Context, userID, nodeID string) error {
	return casDeleteScript.Run(ctx, m.rdb, []string{m.sessionKey(userID)}, nodeID).Err()
}

func (m *RedisManager) Refresh(ctx context.Context, userID, nodeID string) error {
	return casRefreshScript.Run(ctx, m.rdb, []string{m.sessionKey(userID)}, nodeID, m.ttl.Milliseconds()).Err()
}

func (m *RedisManager) GetUserGateway(ctx context.Context, userID string) (string, error) {
	nodeID, err := m.rdb.Get(ctx, m.sessionKey(userID)).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return nodeID, err
}
