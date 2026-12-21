package helps

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestCachedUserID_ReusesWithinTTL(t *testing.T) {
	var c ClientSessions
	defer c.Close()

	first := c.CachedUserID("api-key-1")
	second := c.CachedUserID("api-key-1")

	if first == "" {
		t.Fatal("expected generated user_id to be non-empty")
	}
	if first != second {
		t.Fatalf("expected cached user_id to be reused, got %q and %q", first, second)
	}
}

func TestCachedUserID_ExpiresAfterTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c ClientSessions
		defer c.Close()
		first := c.CachedUserID("example")
		time.Sleep(userIDTTL + time.Second)
		if next := c.CachedUserID("example"); next == "" || next == first {
			t.Fatal("expired value was retained")
		}
	})
}

func TestCachedUserID_IsScopedByAPIKey(t *testing.T) {
	var c ClientSessions
	defer c.Close()

	first := c.CachedUserID("api-key-1")
	second := c.CachedUserID("api-key-2")

	if first == second {
		t.Fatalf("expected different API keys to have different user_ids, got %q", first)
	}
}

func TestCachedUserID_RenewsTTLOnHit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var owner ClientSessions
		defer owner.Close()
		const key = "example"
		id := owner.CachedUserID(key)
		time.Sleep(userIDTTL - time.Minute)
		if owner.CachedUserID(key) != id {
			t.Fatal("expired before TTL")
		}
		time.Sleep(30 * time.Minute)
		if owner.CachedUserID(key) != id {
			t.Fatal("cache hit did not extend retention")
		}
	})
}
