package cache

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestIdleLRURenewsAndReleases(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewIdleLRU[int](time.Minute, 2, 3)
		defer c.Close()
		insert := func(k string, v int) { c.Update(k, func(int, bool) (int, int64) { return v, int64(v) }) }
		insert("a", 1)
		insert("b", 1)
		time.Sleep(50 * time.Second)
		if v, ok := c.Get("a"); !ok || v != 1 {
			t.Fatal("lost active key")
		}
		insert("c", 2)
		if _, ok := c.Get("b"); ok {
			t.Fatal("retained oldest key")
		}
		insert("a", 4)
		if v, ok := c.Get("a"); !ok || v != 1 {
			t.Fatal("oversize attempt displaced prior value")
		}
		time.Sleep(20 * time.Second)
		if _, ok := c.Get("a"); !ok {
			t.Fatal("did not renew active key")
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(c.entries.entries) != 0 || c.entries.timer != nil || c.entries.bytes != 0 {
			t.Fatal("idle entries or timer left running")
		}
	})
}

func TestIdleLRUAtomicUpdateAndShutdown(t *testing.T) {
	c := NewIdleLRU[int](0, 2, 2)
	increment := func() { c.Update("a", func(n int, _ bool) (int, int64) { return n + 1, 1 }) }
	var g sync.WaitGroup
	for range 100 {
		g.Go(increment)
	}
	g.Wait()
	if n, ok := c.Get("a"); n != 100 || !ok || c.entries.timer != nil {
		t.Fatal("invalid counter lifetime")
	}
	c.Close()
	c.Clear()
	increment()
	if _, ok := c.Get("a"); ok {
		t.Fatal("late update resurrected a closed cache")
	}
}
