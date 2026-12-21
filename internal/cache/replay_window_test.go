package cache

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestReplayTimerRenewalAndRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newReplayWindow[int](time.Hour, 2, 3)
		k1, k2, k3 := sessionKeyFor("a", "first"), sessionKeyFor("a", "second"), sessionKeyFor("b", "third")
		w.store(k1, 1, 1)
		w.store(k2, 2, 1)
		time.Sleep(45 * time.Minute)
		if n, ok := w.load(k1); !ok || n != 1 {
			t.Fatal("missing first value")
		}
		w.store(k3, 3, 2)
		if _, ok := w.load(k2); ok {
			t.Fatal("did not evict LRU")
		}
		time.Sleep(30 * time.Minute)
		synctest.Wait()
		w.mu.Lock()
		valid := len(w.entries) == 2 && w.bytes == 3 && w.timer != nil
		w.mu.Unlock()
		if !valid {
			t.Fatal("expired a renewed entry")
		}
		w.store(k1, 4, 2)
		if _, ok := w.load(k3); ok {
			t.Fatal("exceeded byte budget after update")
		}
		if w.store(k1, 5, 4) {
			t.Fatal("accepted oversized write")
		}
		if n, ok := w.load(k1); !ok || n != 4 {
			t.Fatal("lost previous on rejected write")
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if w.timer != nil || w.bytes != 0 || len(w.entries) != 0 || w.order.Len() != 0 {
			t.Fatal("idle owner retained timer or replay")
		}
		w.store(k3, 3, 2)
		w.delete(k3)
		if w.timer != nil {
			t.Fatal("timer retained by empty owner")
		}
	})
}

func TestConversationScopeCloseAndIsolation(t *testing.T) {
	c1, c2 := NewConversations(), NewConversations()
	defer c1.Close()
	defer c2.Close()
	x, y := WithConversations(context.Background(), c1), WithConversations(nil, c2)
	write := func(ctx context.Context) bool {
		return CacheXAIReasoningReplayItemsBestEffort(ctx, "test", "session", [][]byte{[]byte(`{"type":"function_call","call_id":"c","name":"f","arguments":"{}"}`)})
	}
	read := func(ctx context.Context) [][]byte {
		r, _, err := GetXAIReasoningReplayItemsRequired(ctx, "test", "session")
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if !write(x) || len(read(y)) != 0 || len(read(nil)) != 0 {
		t.Fatal("unexpected caller state")
	}
	v := read(x)
	v[0][0] = '!'
	if read(x)[0][0] == '!' {
		t.Fatal("returned cache-owned mutable data")
	}
	if !write(y) {
		t.Fatal("second write")
	}
	c1.Close()
	if write(x) || len(read(x)) != 0 || len(read(y)) != 1 {
		t.Fatal("close leaked or allowed late completion")
	}
}

func TestBoundedReplayKeys(t *testing.T) {
	value := strings.Repeat("z", 10000)
	k := sessionKeyFor(value, value)
	if len(k.group) > 512 || len(k.scope) > 512 || k == sessionKeyFor(value, k.scope) || k == sessionKeyFor(value, value+"y") {
		t.Fatal("key was not bounded or distinct")
	}
}
