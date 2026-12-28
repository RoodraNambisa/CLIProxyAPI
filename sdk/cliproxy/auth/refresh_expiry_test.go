package auth

import (
	"testing"
	"time"
)

func TestRefreshProportionalDelay(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, row := range []struct{ remaining, lead, want time.Duration }{
		{20 * time.Minute, 15 * time.Minute, 5 * time.Minute},
		{10 * time.Minute, 15 * time.Minute, 5 * time.Minute},
		{50 * time.Second, time.Minute, 30 * time.Second},
		{9 * time.Second, time.Minute, 9 * time.Second},
		{0, time.Minute, 0},
	} {
		for _, preferred := range []bool{true, false} {
			a := &Auth{ID: "test", Provider: "fixture", Runtime: schedulerLead(func() *time.Duration { return &row.lead }), LastRefreshedAt: now.Add(-time.Hour), Metadata: map[string]any{"last_refresh": now.Format(time.RFC3339), "expires_at": now.Add(row.remaining).Format(time.RFC3339)}}
			if preferred {
				a.Metadata["refresh_interval_seconds"] = row.lead.Seconds()
			}
			due, ok := nextRefreshCheckAt(now, a, time.Second)
			if !ok || !due.Equal(now.Add(row.want)) {
				t.Errorf("remaining=%s preferred=%v due in %v", row.remaining, preferred, due.Sub(now))
			}
			if !shouldRefreshForExecutor(a, now.Add(row.want), nil) {
				t.Error("timer and admission disagree")
			}
		}
	}
}
func TestRefreshRestoresTimestampWithoutReceipt(t *testing.T) {
	now := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	defer m.TrafficController().Close()
	a := &Auth{Provider: "codex", ID: "restored", Metadata: map[string]any{"last_refresh": now.Format(time.RFC3339), "refresh_token": "fixture", "expires_at": now.Add(time.Hour).Format(time.RFC3339)}}
	got, err := m.Register(WithSkipPersist(t.Context()), a)
	if err != nil || !got.LastRefreshedAt.Equal(now) {
		t.Fatalf("refresh time missing: %v", err)
	}
	if !shouldRefreshForExecutor(got, now, nil) {
		t.Fatal("missing token postponed by last_refresh")
	}
	renewed := got.Clone()
	renewed.Metadata["access_token"] = "fixture"
	stamp := now.Add(time.Second)
	m.stampSuccessfulRefresh(renewed, got, stamp)
	if renewed.Metadata["last_refresh"] != stamp.Format(time.RFC3339Nano) || got.Metadata["last_refresh"] != now.Format(time.RFC3339) {
		t.Fatal("did not isolate durable refresh time")
	}
}
