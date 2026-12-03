package session

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type sessionRedisHook struct{ process redis.ProcessHook }

func (h sessionRedisHook) ProcessHook(redis.ProcessHook) redis.ProcessHook { return h.process }
func (sessionRedisHook) DialHook(next redis.DialHook) redis.DialHook       { return next }
func (sessionRedisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func newTestManager(t *testing.T, process redis.ProcessHook) *RedisManager {
	t.Helper()
	client := redis.NewClient(&redis.Options{})
	t.Cleanup(func() { _ = client.Close() })
	client.AddHook(sessionRedisHook{process: process})
	return NewRedisManager(client, 1500*time.Millisecond)
}

func TestRedisManagerBind(t *testing.T) {
	backendErr := errors.New("redis unavailable")
	for _, tc := range []struct {
		name, previous string
		reply, wantErr error
	}{
		{"first login", "", redis.Nil, nil},
		{"rebind to another gateway", "gw-1", nil, nil},
		{"redis error", "", backendErr, backendErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			m := newTestManager(t, func(_ context.Context, cmd redis.Cmder) error {
				calls++
				if got := fmt.Sprint(cmd.Args()); got != "[set im:session:alice:mobile gw-2\x00connection px 1500 get]" {
					t.Fatalf("unexpected bind command: %s", got)
				}
				cmd.(*redis.StatusCmd).SetVal(tc.previous)
				return tc.reply
			})
			previous, err := m.Bind(context.Background(), "alice:mobile", "gw-2", "connection")
			if previous != tc.previous || !errors.Is(err, tc.wantErr) || calls != 1 {
				t.Fatalf("Bind = (%q, %v), %d calls, want (%q, %v), 1 call", previous, err, calls, tc.previous, tc.wantErr)
			}
		})
	}
}

func TestRedisManagerGetUserGateway(t *testing.T) {
	backendErr := errors.New("redis unavailable")
	for _, tc := range []struct {
		name, gateway  string
		reply, wantErr error
	}{
		{"online", "gw-2", nil, nil},
		{"offline", "", redis.Nil, nil},
		{"redis error", "", backendErr, backendErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			m := newTestManager(t, func(_ context.Context, cmd redis.Cmder) error {
				calls++
				if got := fmt.Sprint(cmd.Args()); got != "[get im:session:alice:mobile]" {
					t.Fatalf("unexpected lookup command: %s", got)
				}
				cmd.(*redis.StringCmd).SetVal(tc.gateway)
				return tc.reply
			})
			gateway, err := m.GetUserGateway(context.Background(), "alice:mobile")
			if gateway != tc.gateway || !errors.Is(err, tc.wantErr) || calls != 1 {
				t.Fatalf("GetUserGateway = (%q, %v), %d calls, want (%q, %v), 1 call", gateway, err, calls, tc.gateway, tc.wantErr)
			}
		})
	}
}

func TestRedisManagerConditionalUpdates(t *testing.T) {
	ctx := context.Background()
	backendErr := errors.New("redis unavailable")
	for _, operation := range []struct {
		name   string
		run    func(*RedisManager) error
		script string
		args   []any
	}{
		{
			name:   "unbind",
			run:    func(m *RedisManager) error { return m.Unbind(ctx, "alice:mobile", "gw-1", "connection") },
			script: `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) end return 0`,
			args:   []any{1, "im:session:alice:mobile", "gw-1\x00connection"},
		},
		{
			name:   "refresh",
			run:    func(m *RedisManager) error { return m.Refresh(ctx, "alice:mobile", "gw-1", "connection") },
			script: `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("PEXPIRE", KEYS[1], ARGV[2]) end return 0`,
			args:   []any{1, "im:session:alice:mobile", "gw-1\x00connection", int64(1500)},
		},
	} {
		t.Run(operation.name, func(t *testing.T) {
			for _, tc := range []struct {
				name      string
				value     int64
				err       error
				cacheMiss bool
			}{
				{name: "owner matched", value: 1, cacheMiss: true},
				{name: "different owner", value: 0},
				{name: "redis error", err: backendErr},
			} {
				t.Run(tc.name, func(t *testing.T) {
					var commands []string
					var digest any
					m := newTestManager(t, func(_ context.Context, cmd redis.Cmder) error {
						commands = append(commands, cmd.Name())
						args := cmd.Args()
						if len(args) < 2 || !slices.Equal(args[2:], operation.args) {
							t.Fatalf("script arguments = %v, want %v after command and script", args, operation.args)
						}
						switch cmd.Name() {
						case "evalsha":
							digest = args[1]
							if tc.cacheMiss {
								return redis.ErrNoScript
							}
						case "eval":
							source, ok := args[1].(string)
							if !ok || strings.Join(strings.Fields(source), " ") != operation.script {
								t.Fatalf("unexpected Lua source: %v", args[1])
							}
							if digest != redis.NewScript(source).Hash() {
								t.Fatalf("EVALSHA digest %v does not match EVAL source", digest)
							}
						default:
							t.Fatalf("unexpected Redis command: %v", args)
						}
						cmd.(*redis.Cmd).SetVal(tc.value)
						return tc.err
					})
					wantCommands := []string{"evalsha"}
					if tc.cacheMiss {
						wantCommands = append(wantCommands, "eval")
					}
					if err := operation.run(m); !errors.Is(err, tc.err) || !slices.Equal(commands, wantCommands) {
						t.Fatalf("error = %v, commands = %v, want %v, %v", err, commands, tc.err, wantCommands)
					}
				})
			}
		})
	}
}

func TestRedisManagerStaleConnectionLeavesCurrentRoute(t *testing.T) {
	var stored string
	var refreshed int
	ctx := t.Context()
	m := newTestManager(t, func(_ context.Context, cmd redis.Cmder) error {
		args := cmd.Args()
		switch cmd.Name() {
		case "set":
			previous := stored
			stored = args[2].(string)
			cmd.(*redis.StatusCmd).SetVal(previous)
			if previous == "" {
				return redis.Nil
			}
		case "get":
			cmd.(*redis.StringCmd).SetVal(stored)
		case "evalsha":
			return redis.ErrNoScript
		case "eval":
			if args[4] == stored {
				if len(args) == 5 {
					stored = ""
				} else {
					refreshed++
				}
			}
		default:
			t.Fatalf("unexpected Redis command: %v", args)
		}
		return nil
	})
	for _, conn := range []string{"old", "new"} {
		if _, err := m.Bind(ctx, "alice", "gw-1", conn); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Refresh(ctx, "alice", "gw-1", "old"); err != nil {
		t.Fatal(err)
	}
	if err := m.Unbind(ctx, "alice", "gw-1", "old"); err != nil {
		t.Fatal(err)
	}
	if got, err := m.GetUserGateway(ctx, "alice"); err != nil || got != "gw-1" || refreshed != 0 {
		t.Fatalf("current gateway = %q, refreshes = %d, err = %v", got, refreshed, err)
	}
	if err := m.Refresh(ctx, "alice", "gw-1", "new"); err != nil || refreshed != 1 {
		t.Fatalf("current owner renewal count = %d, err = %v", refreshed, err)
	}
}
