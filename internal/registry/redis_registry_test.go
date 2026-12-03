package registry

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
)

type registryRedisHook struct{ process redis.ProcessHook }

func (h registryRedisHook) ProcessHook(redis.ProcessHook) redis.ProcessHook { return h.process }
func (registryRedisHook) DialHook(next redis.DialHook) redis.DialHook       { return next }
func (registryRedisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func newTestRegistry(t *testing.T, ttl time.Duration, process redis.ProcessHook) *RedisRegistry {
	t.Helper()
	client := redis.NewClient(&redis.Options{})
	t.Cleanup(func() { _ = client.Close() })
	client.AddHook(registryRedisHook{process: process})
	return NewRedisRegistry(client, ttl)
}

func TestRedisRegistryLeaseCommands(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		args string
		run  func(*RedisRegistry) error
	}{
		{"register with TTL", "[set im:node:gw:1 :8081 ex 15]", func(r *RedisRegistry) error {
			return r.Register(ctx, "gw:1", ":8081")
		}},
		{"unregister", "[del im:node:gw:1]", func(r *RedisRegistry) error {
			return r.Unregister(ctx, "gw:1")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backendErr := errors.New("redis unavailable")
			for _, result := range []struct {
				name string
				err  error
			}{
				{name: "success"},
				{name: "redis error", err: backendErr},
			} {
				t.Run(result.name, func(t *testing.T) {
					calls := 0
					r := newTestRegistry(t, 15*time.Second, func(_ context.Context, cmd redis.Cmder) error {
						calls++
						if got := fmt.Sprint(cmd.Args()); got != tc.args {
							t.Errorf("Redis command = %s, want %s", got, tc.args)
						}
						return result.err
					})
					if err := tc.run(r); !errors.Is(err, result.err) || calls != 1 {
						t.Fatalf("error = %v, Redis calls = %d, want %v and 1 call", err, calls, result.err)
					}
				})
			}
		})
	}
}

func TestRedisRegistryIsNodeAlive(t *testing.T) {
	backendErr := errors.New("redis unavailable")
	for _, tc := range []struct {
		name  string
		count int64
		err   error
		want  bool
	}{
		{"live", 1, nil, true},
		{"missing or expired", 0, nil, false},
		{"redis error", 0, backendErr, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRegistry(t, time.Minute, func(_ context.Context, cmd redis.Cmder) error {
				if got := fmt.Sprint(cmd.Args()); got != "[exists im:node:gw-2]" {
					t.Fatalf("Redis command = %s", got)
				}
				cmd.(*redis.IntCmd).SetVal(tc.count)
				return tc.err
			})
			alive, err := r.IsNodeAlive(context.Background(), "gw-2")
			if alive != tc.want || !errors.Is(err, tc.err) {
				t.Fatalf("IsNodeAlive = (%t, %v), want (%t, %v)", alive, err, tc.want, tc.err)
			}
		})
	}
}

func TestRedisRegistryListNodes(t *testing.T) {
	type page struct {
		cursor uint64
		keys   []string
		next   uint64
		err    error
	}
	backendErr := errors.New("redis unavailable")
	for _, tc := range []struct {
		name  string
		pages []page
		want  []string
		err   error
	}{
		{"empty", []page{{}}, nil, nil},
		{"all pages including an empty intermediate page", []page{
			{keys: []string{"im:node:gw-1"}, next: 7},
			{cursor: 7, next: 42},
			{cursor: 42, keys: []string{"im:node:gw:2"}},
		}, []string{"gw-1", "gw:2"}, nil},
		{"discard partial results on scan error", []page{
			{keys: []string{"im:node:gw-1"}, next: 7},
			{cursor: 7, err: backendErr},
		}, nil, backendErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			r := newTestRegistry(t, time.Minute, func(_ context.Context, cmd redis.Cmder) error {
				if calls >= len(tc.pages) {
					t.Fatalf("unexpected Redis command: %v", cmd.Args())
				}
				p := tc.pages[calls]
				calls++
				want := fmt.Sprintf("[scan %d match im:node:* count 100]", p.cursor)
				if got := fmt.Sprint(cmd.Args()); got != want {
					t.Fatalf("Redis command = %s, want %s", got, want)
				}
				cmd.(*redis.ScanCmd).SetVal(p.keys, p.next)
				return p.err
			})
			nodes, err := r.ListNodes(context.Background())
			if !slices.Equal(nodes, tc.want) || !errors.Is(err, tc.err) || calls != len(tc.pages) {
				t.Fatalf("ListNodes = (%v, %v), %d scans, want (%v, %v), %d scans", nodes, err, calls, tc.want, tc.err, len(tc.pages))
			}
		})
	}
}

func TestRedisRegistryHeartbeat(t *testing.T) {
	for _, tc := range []struct {
		name          string
		ttl, interval time.Duration
		command       string
	}{
		{"TTL divided by three", 9 * time.Second, 3 * time.Second, "[set im:node:gw-1 :8081 ex 9]"},
		{"one second minimum", 600 * time.Millisecond, time.Second, "[set im:node:gw-1 :8081 px 600]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				r := newTestRegistry(t, tc.ttl, func(_ context.Context, cmd redis.Cmder) error {
					n := calls.Add(1)
					if got := fmt.Sprint(cmd.Args()); got != tc.command {
						t.Errorf("heartbeat command = %s, want %s", got, tc.command)
					}
					if n == 1 {
						return errors.New("temporary Redis error")
					}
					return nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				r.StartHeartbeat(ctx, "gw-1", ":8081")

				time.Sleep(tc.interval - time.Millisecond)
				synctest.Wait()
				if got := calls.Load(); got != 0 {
					t.Fatalf("renewals before first tick = %d, want 0", got)
				}
				time.Sleep(2 * time.Millisecond)
				synctest.Wait()
				if got := calls.Load(); got != 1 {
					t.Fatalf("renewals after first tick = %d, want 1", got)
				}
				time.Sleep(tc.interval)
				synctest.Wait()
				if got := calls.Load(); got != 2 {
					t.Fatalf("renewals after temporary error = %d, want 2", got)
				}
				cancel()
				synctest.Wait()
				time.Sleep(2 * tc.interval)
				synctest.Wait()
				if got := calls.Load(); got != 2 {
					t.Fatalf("renewals after cancellation = %d, want 2", got)
				}
			})
		})
	}
}
