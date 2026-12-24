package cache

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"weak"
)

func TestCodexAliasesBoundsAndExpiry(t *testing.T) {
	c := NewCodexIdentityAliases()
	t.Cleanup(c.Close)
	now := time.Unix(100, 0)
	c.now = func() time.Time { return now }
	for i := 0; i < 110000; i++ {
		c.Put(CodexIdentityAlias{Scope: "a", Role: "conversation", Original: strings.Repeat("x", 700), Mapped: fmt.Sprint(i)})
	}
	count, size := 0, 0
	for i := range c.shards {
		count += len(c.shards[i].entries)
		size += c.shards[i].bytes
	}
	if count == 0 || count != int(c.count.Load()) || size < count*700 || count > CodexIdentityAliasLimit || size > CodexIdentityAliasBytes {
		t.Fatalf("unbounded: %d %d", count, size)
	}
	c.Put(CodexIdentityAlias{Scope: "a", Role: "turn", Original: strings.Repeat("x", 4096), Mapped: "too-big"})
	if _, ok := c.Get("turn", "too-big"); ok {
		t.Fatal("oversize cached")
	}
	now = now.Add(CodexIdentityAliasTTL)
	c.Prune()
	for i := range c.shards {
		if c.shards[i].entries != nil || c.shards[i].bytes != 0 {
			t.Fatal("expired references retained")
		}
	}
}
func TestCodexAliasConvergenceHasNoArbitraryInverse(t *testing.T) {
	c := NewCodexIdentityAliases()
	t.Cleanup(c.Close)
	c.Put(CodexIdentityAlias{Scope: "a", Generation: "1", Role: "conversation", Original: "one", Mapped: "slot"})
	c.Put(CodexIdentityAlias{Scope: "a", Generation: "1", Role: "conversation", Original: "two", Mapped: "slot"})
	got, ok := c.Get("conversation", "slot")
	if !ok || !got.Converged || got.Original != "" {
		t.Fatalf("ambiguous inverse: %+v", got)
	}
}

func aliasTimerRunning(aliases *CodexIdentityAliases) bool {
	aliases.timerMu.Lock()
	defer aliases.timerMu.Unlock()
	return aliases.timer != nil
}

func TestCodexAliasTimerFollowsLiveEntries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var aliases CodexIdentityAliases
		defer aliases.Close()
		if aliases.Canonical("untouched") != "untouched" || aliases.shards != nil || aliasTimerRunning(&aliases) {
			t.Fatal("an empty read allocated storage")
		}
		value := CodexIdentityAlias{Scope: "example", Generation: "1", Original: "original", Mapped: "returned", Role: "cache"}
		for range 2 {
			aliases.Put(value)
			time.Sleep(CodexIdentityAliasTTL - time.Minute)
			synctest.Wait()
			if aliases.Canonical("returned") != "original" {
				t.Fatal("unexpired alias was lost")
			}
			time.Sleep(time.Minute * 2)
			synctest.Wait()
			if aliases.count.Load() != 1 || !aliasTimerRunning(&aliases) {
				t.Fatal("live alias lost its maintenance timer")
			}
			time.Sleep(CodexIdentityAliasTTL)
			synctest.Wait()
			if aliases.count.Load() != 0 || aliasTimerRunning(&aliases) {
				t.Fatal("idle aliases retained state or a timer")
			}
		}
	})
}

func TestAliasCloseRacesFirstWriterAndLateReaders(t *testing.T) {
	for range 20 {
		var aliases CodexIdentityAliases
		value := CodexIdentityAlias{Scope: "example", Generation: "1", Original: "private", Mapped: "returned", Role: "conversation"}
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range 12 {
			wg.Go(func() {
				<-start
				switch i % 6 {
				case 0:
					aliases.Close()
				case 1:
					aliases.Prune()
				case 2:
					aliases.RemoveGeneration("example", "1")
				case 3:
					_ = aliases.Canonical("returned")
				default:
					aliases.Put(value)
				}
			})
		}
		close(start)
		wg.Wait()
		aliases.Put(value)
		if aliases.count.Load() != 0 || aliasTimerRunning(&aliases) || aliases.Canonical("returned") != "returned" {
			t.Fatal("sealed aliases retained data or accepted a late write")
		}
		for i := range aliases.shards {
			s := &aliases.shards[i]
			if s.order.Len() != 0 || s.bytes != 0 || len(s.entries) != 0 {
				t.Fatal("shard retained aliases after close")
			}
		}
	}
}

func TestInvalidAliasDoesNotEvictTheCurrentEntry(t *testing.T) {
	var aliases CodexIdentityAliases
	defer aliases.Close()
	value := CodexIdentityAlias{Scope: "example", Original: "original", Mapped: "returned", Role: "conversation"}
	aliases.Put(value)
	value.SessionSlot = strings.Repeat("x", CodexIdentityAliasBytes/codexAliasShards)
	aliases.Put(value)
	if aliases.Canonical("returned") != "original" {
		t.Fatal("oversized replacement evicted current alias")
	}
}

func TestAliasTimerDoesNotOwnAnAbandonedCache(t *testing.T) {
	owner := func() weak.Pointer[CodexIdentityAliases] {
		aliases := NewCodexIdentityAliases()
		aliases.Put(CodexIdentityAlias{Role: "cache", Scope: "example", Original: "key", Mapped: "alias"})
		if !aliasTimerRunning(aliases) {
			t.Fatal("missing expiry timer")
		}
		return weak.Make(aliases)
	}()
	for range 8 {
		runtime.GC()
		if owner.Value() == nil {
			return
		}
	}
	t.Fatal("the timer retained an unreferenced cache")
}
