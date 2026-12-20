package usage

import (
	"context"
	"testing"
)

func TestMediaOwnershipAtQueueBoundary(t *testing.T) {
	manager := NewManager(2)
	defer manager.Stop()
	start := make(chan struct{})
	got := make(chan *MediaUsage, 1)
	manager.Register(managerPluginFunc(func(_ context.Context, r Record) { <-start; got <- r.Media }))
	m := &MediaUsage{Kind: "live", Status: "reported", Seconds: 8.8}
	manager.Publish(t.Context(), Record{Media: m})
	m.Seconds = 0
	close(start)
	if err := manager.Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if copy := <-got; copy == m || copy.Seconds != 8.8 {
		t.Fatalf("usage borrowed caller's state: %+v", copy)
	}
}
