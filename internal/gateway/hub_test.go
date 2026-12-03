package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"go-im/internal/metrics"
	"go-im/internal/protocol"

	dto "github.com/prometheus/client_model/go"
)

type sessionStub struct {
	bind    func(context.Context, string, string, string) (string, error)
	unbind  func(context.Context, string, string, string) error
	refresh func(context.Context, string, string, string) error
}

func (s sessionStub) Bind(ctx context.Context, user, node, conn string) (string, error) {
	if s.bind != nil {
		return s.bind(ctx, user, node, conn)
	}
	return "", nil
}

func (s sessionStub) Unbind(ctx context.Context, user, node, conn string) error {
	if s.unbind != nil {
		return s.unbind(ctx, user, node, conn)
	}
	return nil
}

func (s sessionStub) Refresh(ctx context.Context, user, node, conn string) error {
	if s.refresh != nil {
		return s.refresh(ctx, user, node, conn)
	}
	return nil
}

func (sessionStub) GetUserGateway(context.Context, string) (string, error) {
	panic("unexpected session lookup")
}

func TestHubRegistrationAndDuplicateLogin(t *testing.T) {
	ctx := t.Context()
	var calls []string
	hub := NewHub("local", sessionStub{
		bind: func(_ context.Context, user, node, conn string) (string, error) {
			calls = append(calls, "bind:"+user+":"+node+":"+conn)
			return "", nil
		},
		unbind: func(_ context.Context, user, node, conn string) error {
			calls = append(calls, "unbind:"+user+":"+node+":"+conn)
			return nil
		},
		refresh: func(_ context.Context, user, node, conn string) error {
			calls = append(calls, "refresh:"+user+":"+node+":"+conn)
			return nil
		},
	})
	old := NewClient("alice", nil, hub, nil, 1)
	current := NewClient("alice", nil, hub, nil, 1)
	for _, client := range []*Client{old, current} {
		if err := hub.Register(ctx, client); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { hub.Unregister(ctx, client) })
		if got := hub.OnlineCount(); got != 1 {
			t.Fatalf("OnlineCount = %d, want 1", got)
		}
	}
	assertKick(t, old, "logged in from another connection")
	select {
	case pkt := <-current.kickCh:
		t.Fatalf("replacement client was kicked: %+v", pkt)
	default:
	}

	hub.Unregister(ctx, old)
	pkt := protocol.Packet{Type: protocol.TypeChat, MsgID: "replacement"}
	if !hub.SendToLocalUser("alice", pkt) {
		t.Fatal("stale unregister removed the replacement client")
	}
	assertQueuedPacket(t, current, pkt)
	hub.RefreshSession(ctx, current)
	hub.Unregister(ctx, current)
	hub.Unregister(ctx, current)
	if got := hub.OnlineCount(); got != 0 {
		t.Errorf("OnlineCount after unregister = %d, want 0", got)
	}
	if old.connID == "" || old.connID == current.connID {
		t.Fatal("connections must have distinct owners")
	}
	want := []string{
		"bind:alice:local:" + old.connID, "bind:alice:local:" + current.connID,
		"unbind:alice:local:" + old.connID, "refresh:alice:local:" + current.connID, "unbind:alice:local:" + current.connID,
	}
	if !slices.Equal(calls, want) {
		t.Errorf("session calls = %v, want %v", calls, want)
	}
}

func TestHubCrossNodeKickAndBindFailure(t *testing.T) {
	bindErr := errors.New("bind unavailable")
	for _, tc := range []struct {
		name, previousNode string
		bindErr            error
		wantKick           bool
	}{
		{name: "previous gateway", previousNode: "remote", wantKick: true},
		{name: "same gateway", previousNode: "local"},
		{name: "no previous gateway"},
		{name: "bind failure", previousNode: "remote", bindErr: bindErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hub := NewHub("local", sessionStub{
				bind: func(context.Context, string, string, string) (string, error) {
					return tc.previousNode, tc.bindErr
				},
			})
			var kicks []string
			hub.SetCrossNodeKickHandler(func(_ context.Context, node, user string) error {
				kicks = append(kicks, node+":"+user)
				return errors.New("kick publish failed")
			})
			client := NewClient("alice", nil, hub, nil, 1)
			t.Cleanup(func() { hub.Unregister(t.Context(), client) })
			if err := hub.Register(t.Context(), client); !errors.Is(err, tc.bindErr) {
				t.Fatalf("Register error = %v, want %v", err, tc.bindErr)
			}
			var want []string
			if tc.wantKick {
				want = []string{"remote:alice"}
			}
			if !slices.Equal(kicks, want) {
				t.Errorf("published kicks = %v, want %v", kicks, want)
			}
			if hub.KickLocalUser("missing") || !hub.KickLocalUser("alice") {
				t.Fatal("KickLocalUser should find only the locally registered user")
			}
			assertKick(t, client, "logged in from another gateway")
		})
	}
}

func TestHubQueueLocalPacketBackpressure(t *testing.T) {
	hub := NewHub("local", nil)
	client := NewClient("bob", nil, hub, nil, 1)
	if err := hub.Register(t.Context(), client); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { hub.Unregister(t.Context(), client) })
	first := protocol.Packet{Type: protocol.TypeChat, To: "bob", MsgID: "first"}
	second := protocol.Packet{Type: protocol.TypeChat, To: "bob", MsgID: "second"}
	if online, queued := hub.QueueLocalPacket("missing", first); online || queued {
		t.Fatalf("offline result = (%t, %t), want (false, false)", online, queued)
	}
	if hub.SendToLocalUser("missing", first) || !hub.SendToLocalUser("bob", first) {
		t.Fatal("SendToLocalUser should accept only the online user's packet")
	}
	dropped := func() float64 {
		var metric dto.Metric
		if err := metrics.SendQueueDroppedTotal.Write(&metric); err != nil {
			t.Fatal(err)
		}
		return metric.GetCounter().GetValue()
	}
	before := dropped()
	result := make(chan [2]bool, 1)
	go func() {
		online, queued := hub.QueueLocalPacket("bob", second)
		result <- [2]bool{online, queued}
	}()
	select {
	case got := <-result:
		if got != [2]bool{true, false} {
			t.Errorf("full queue result = (%t, %t), want (true, false)", got[0], got[1])
		}
	case <-time.After(5 * time.Second):
		// Release a sender if a regression changed enqueue into a blocking send.
		<-client.sendCh
		t.Fatal("QueueLocalPacket blocked on a full queue")
	}
	if delta := dropped() - before; delta != 1 {
		t.Errorf("dropped counter increment = %v, want 1", delta)
	}
	assertQueuedPacket(t, client, first)
	if !hub.SendToLocalUser("bob", second) {
		t.Fatal("send failed after draining the queue")
	}
	assertQueuedPacket(t, client, second)
	close(client.done)
	if online, queued := hub.QueueLocalPacket("bob", second); !online || queued {
		t.Errorf("closed client result = (%t, %t), want (true, false)", online, queued)
	}
}

func TestHubConcurrentReadsAndWrites(t *testing.T) {
	ctx := t.Context()
	hub := NewHub("local", nil)
	const workers = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		user := fmt.Sprintf("user-%d", i)
		wg.Go(func() {
			<-start
			for j := range 12 {
				client := NewClient(user, nil, hub, nil, 1)
				if err := hub.Register(ctx, client); err != nil {
					t.Error(err)
					return
				}
				pkt := protocol.Packet{Type: protocol.TypeChat, To: user, Seq: uint64(j + 1)}
				if count := hub.OnlineCount(); count < 1 || count > workers {
					t.Errorf("OnlineCount = %d, want between 1 and %d", count, workers)
				}
				if !hub.SendToLocalUser(user, pkt) {
					t.Errorf("send failed for %s", user)
				}
				if !hub.KickLocalUser(user) {
					t.Errorf("kick failed for %s", user)
				}
				hub.Unregister(ctx, client)
				if online, queued := hub.QueueLocalPacket(user, pkt); online || queued {
					t.Errorf("unregistered user %s is still reachable", user)
				}
			}
		})
	}
	close(start)
	wg.Wait()
	if got := hub.OnlineCount(); got != 0 {
		t.Errorf("OnlineCount after all workers finished = %d, want 0", got)
	}
}

func assertKick(t *testing.T, client *Client, reason string) {
	t.Helper()
	select {
	case pkt := <-client.kickCh:
		if pkt.Type != protocol.TypeKick || pkt.Error != reason || pkt.Timestamp <= 0 {
			t.Fatalf("kick = %+v, want reason %q and timestamp", pkt, reason)
		}
	default:
		t.Fatal("expected a kick packet")
	}
}

func assertQueuedPacket(t *testing.T, client *Client, want protocol.Packet) {
	t.Helper()
	select {
	case data := <-client.sendCh:
		var got protocol.Packet
		if err := json.Unmarshal(data, &got); err != nil || got != want {
			t.Fatalf("queued packet = %+v, %v; want %+v", got, err, want)
		}
	default:
		t.Fatal("send queue is empty")
	}
}

func TestHubReconnectWhileOldUnbindIsPending(t *testing.T) {
	var mu sync.Mutex
	var owner, oldID string
	unbindStarted := make(chan struct{})
	unbindResume := make(chan struct{})
	var resumeOnce sync.Once
	resume := func() { resumeOnce.Do(func() { close(unbindResume) }) }
	defer resume()

	hub := NewHub("local", sessionStub{
		bind: func(_ context.Context, _, _ string, conn string) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			owner = conn
			return "", nil
		},
		unbind: func(ctx context.Context, _, _ string, conn string) error {
			if conn == oldID {
				close(unbindStarted)
				select {
				case <-unbindResume:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if owner == conn {
				owner = ""
			}
			return nil
		},
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	old := NewClient("alice", nil, hub, nil, 1)
	oldID = old.connID
	if err := hub.Register(ctx, old); err != nil {
		t.Fatal(err)
	}
	oldDone := make(chan struct{})
	go func() {
		defer close(oldDone)
		hub.Unregister(ctx, old)
	}()
	select {
	case <-unbindStarted:
	case <-ctx.Done():
		t.Fatal("old connection never entered Redis cleanup")
	}
	current := NewClient("alice", nil, hub, nil, 1)
	if err := hub.Register(ctx, current); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { hub.Unregister(context.Background(), current) })
	resume()
	<-oldDone
	mu.Lock()
	got := owner
	mu.Unlock()
	if got != current.connID || hub.OnlineCount() != 1 {
		t.Fatalf("old cleanup removed replacement route: owner=%q online=%d", got, hub.OnlineCount())
	}
}
