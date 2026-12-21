package proxyutil

import (
	"fmt"
	"net/http"
	"sync"
	"testing"
)

func TestTransportPoolEvictsLeastRecentlyUsed(t *testing.T) {
	var p TransportPool
	defer p.Close()
	slot := func(i int) TransportKey { return TransportKey{AuthID: fmt.Sprint(i), Protocol: "http"} }
	acquire := func(i int) IdleTransport {
		return p.Acquire(slot(i), [32]byte{}, func() IdleTransport { return &http.Transport{} })
	}
	first := acquire(0)
	for i := 1; i < MaxPooledTransports; i++ {
		acquire(i)
	}
	if acquire(0) != first {
		t.Fatal("live entry not reused")
	}
	acquire(MaxPooledTransports)
	if len(p.entries) != MaxPooledTransports || p.entries[slot(1)] != nil || acquire(0) != first {
		t.Fatal("pool size or LRU ordering changed")
	}
}

func TestTransportPoolConcurrentShutdown(t *testing.T) {
	var p TransportPool
	var workers sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 20; i++ {
		workers.Go(func() {
			<-start
			for j := 0; j < 80; j++ {
				tr := p.Acquire(TransportKey{Protocol: "h1", AuthID: "a"}, [32]byte{byte(i)}, func() IdleTransport { return &http.Transport{} })
				if tr == nil {
					t.Error("lost in-flight transport")
				}
				if j%3 == 0 {
					p.EvictAuth("a")
				}
			}
		})
	}
	close(start)
	p.Close()
	workers.Wait()
	if len(p.entries) != 0 {
		t.Fatal("pool reopened after shutdown")
	}
}
