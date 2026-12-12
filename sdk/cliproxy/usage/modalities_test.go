package usage

import (
	"context"
	"testing"
)

type modalitySink chan Record

func (s modalitySink) HandleUsage(_ context.Context, r Record) { s <- r }

func TestUsageModalitiesDetachedOnPublish(t *testing.T) {
	m := NewManager(1)
	defer m.Stop()
	sink := make(modalitySink, 1)
	m.Register(sink)
	count := int64(7)
	r := Record{}
	r.Detail.AudioInputTokens = &count
	m.Publish(t.Context(), r)
	count = 50
	if err := m.Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if *(<-sink).Detail.AudioInputTokens != 7 {
		t.Fatal("queue retained caller's audio count")
	}
}
