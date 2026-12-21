package usage

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestCallerCountsContextRange(t *testing.T) {
	now := time.Now().UTC()
	const day = 24 * time.Hour
	for _, tc := range []struct {
		name      string
		step, age time.Duration
	}{
		{"minute", time.Minute, time.Hour},
		{"hour", time.Hour, 15 * day},
		{"day", day, 410 * day},
		{"future", day, -4 * day},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewRequestStatistics()
			start := now.Add(-tc.age).Truncate(tc.step)
			from := start.Add(tc.step / 2)
			to := from.Add(2 * tc.step)
			for _, r := range []coreusage.Record{
				{APIKey: "excluded", RequestedAt: to},
				{APIKey: "left", RequestedAt: from},
				{APIKey: "excluded", RequestedAt: from.Add(-time.Nanosecond)},
				{APIKey: "right", RequestedAt: to.Add(-time.Nanosecond)},
				{APIKey: "left", RequestedAt: start.Add(tc.step), Failed: true},
				{APIKey: "right", RequestedAt: start.Add(tc.step)},
				{APIKey: "aux", RequestedAt: from, Auxiliary: true},
				{APIKey: "attempt", RequestedAt: start.Add(tc.step), ImageAggregation: coreusage.ImageAggregation{Role: "attempt"}},
			} {
				s.Record(t.Context(), r)
			}
			if !s.window.index.dirty {
				t.Fatal("expected an unsorted history")
			}
			for _, q := range []struct {
				r    TimeRange
				want map[string]int64
			}{
				{TimeRange{From: from, To: to}, map[string]int64{"left": 2, "right": 2}},
				{TimeRange{From: from, To: from.Add(time.Nanosecond)}, map[string]int64{"left": 1}},
				{TimeRange{To: from}, map[string]int64{"excluded": 1}},
				{TimeRange{From: to}, map[string]int64{"excluded": 1}},
				{TimeRange{}, map[string]int64{"left": 2, "right": 2, "excluded": 2}},
			} {
				got, extra, err := s.CallerCountsContext(t.Context(), q.r, 0)
				if err != nil || !maps.Equal(got, q.want) || extra != nil {
					t.Fatalf("range %v: counts %v, extra %d, error %v", q.r, got, len(extra), err)
				}
			}
			if !s.window.index.dirty {
				t.Fatal("caller counts sorted the global detail index")
			}
		})
	}
}

func TestCallerCountsContextSeparatesRedactionKeys(t *testing.T) {
	s := NewRequestStatistics()
	start := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for i, api := range []string{"past", "past", "current", "outside", "current", "aux", "too-long-for-note"} {
		s.Record(t.Context(), coreusage.Record{APIKey: api, Model: strconv.Itoa(i), RequestedAt: start.Add(time.Duration(i) * time.Minute), Auxiliary: api == "aux"})
	}
	if removed := s.SetMemoryRetention(4, 0); removed != 3 {
		t.Fatalf("evictions = %d", removed)
	}
	r := TimeRange{From: start.Add(4 * time.Minute), To: start.Add(6 * time.Minute)}
	counts, extra, err := s.CallerCountsContext(t.Context(), r, len("outside"))
	if err != nil || !maps.Equal(counts, map[string]int64{"current": 1}) ||
		!maps.Equal(extra, map[string]struct{}{"past": {}, "outside": {}, "aux": {}}) {
		t.Fatalf("counts %v, redaction-only keys %v, error %v", counts, extra, err)
	}
	clear(counts)
	clear(extra)
	counts, extra, err = s.CallerCountsContext(t.Context(), TimeRange{}, len("past"))
	if err != nil || !maps.Equal(counts, map[string]int64{"current": 1, "outside": 1, "too-long-for-note": 1}) ||
		!maps.Equal(extra, map[string]struct{}{"past": {}, "aux": {}}) {
		t.Fatalf("all retained counts %v, redaction-only keys %v, error %v", counts, extra, err)
	}
}

func TestRetainedCallerKeysDistinguishUncountedFromArchived(t *testing.T) {
	const active, uncounted, past = "active", "auxiliary-without-a-request", "old"
	s := NewRequestStatistics()
	start := time.Now().UTC().Add(-time.Hour)
	for i, api := range []string{past, uncounted, active, uncounted} {
		s.Record(t.Context(), coreusage.Record{
			APIKey: api, Model: "fixture", RequestedAt: start.Add(time.Duration(i) * time.Second), Auxiliary: i == 3,
		})
	}
	if n := s.SetMemoryRetention(2, 0); n != 2 {
		t.Fatalf("retired %d rows, want 2", n)
	}
	for _, maxNoteBytes := range []int{0, len(past), 128} {
		keys, extra, err := s.RetainedCallerKeysContext(t.Context(), maxNoteBytes)
		if err != nil || !maps.Equal(keys, map[string]int64{active: 1, uncounted: 0}) {
			t.Fatal("a retained key disappeared or an archive-only key became selectable")
		}
		_, archived := extra[past]
		if archived != (maxNoteBytes > 0) || len(extra) > 1 {
			t.Fatal("unexpected redaction keys")
		}
		counts, _, err := s.CallerCountsContext(t.Context(), TimeRange{}, maxNoteBytes)
		if err != nil || !maps.Equal(counts, map[string]int64{active: 1}) {
			t.Fatal("a zero-count key became a caller candidate")
		}
	}
}

func TestCallerCountsContextCancelsWaiting(t *testing.T) {
	for _, stage := range []string{"enqueue", "flush", "read_lock"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := NewRequestStatistics()
				switch stage {
				case "enqueue":
					s.batch = &usageBatcher{queue: make(chan usageBatchItem)}
				case "flush":
					s.batch = &usageBatcher{queue: make(chan usageBatchItem, 1)}
				case "read_lock":
					s.mu.Lock()
					defer s.mu.Unlock()
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
				defer cancel()
				counts, extra, err := s.CallerCountsContext(ctx, TimeRange{}, 64)
				if !errors.Is(err, context.DeadlineExceeded) || counts != nil || extra != nil {
					t.Fatalf("expected a cancelled read without partial data, got %v", err)
				}
			})
		})
	}
}

func TestCallerCountsContextDropsPartialResults(t *testing.T) {
	s := NewRequestStatistics()
	for i := range 64 {
		s.Record(t.Context(), coreusage.Record{APIKey: "fixture-" + strconv.Itoa(i), Model: "fixture"})
	}
	ctx := &cancelQueryAfterChecks{Context: t.Context()}
	ctx.remaining.Store(8)
	counts, extra, err := s.CallerCountsContext(ctx, TimeRange{}, 64)
	if !errors.Is(err, context.Canceled) || counts != nil || extra != nil {
		t.Fatalf("expected cancellation without partial data, got %v", err)
	}
	if !s.mu.TryLock() {
		t.Fatal("read lock still held after cancellation")
	}
	s.mu.Unlock()
}

func TestCallerCountsContextNarrowWindowIncludesLateArrivals(t *testing.T) {
	s := NewRequestStatistics()
	base := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
	for second := range 60 {
		s.Record(t.Context(), coreusage.Record{APIKey: "sorted", RequestedAt: base.Add(time.Duration(second) * time.Second)})
	}
	from := base.Add(10 * time.Second)
	r := TimeRange{From: from, To: from.Add(time.Second)}
	for _, at := range []time.Time{from, from.Add(time.Millisecond), r.To, base.Add(-time.Minute)} {
		s.Record(t.Context(), coreusage.Record{APIKey: "late", RequestedAt: at})
	}
	want := map[string]int64{"sorted": 1, "late": 2}
	for _, sorted := range []bool{false, true} {
		if sorted {
			if _, err := s.DetailsContext(t.Context(), DetailQuery{TimeRange: r}); err != nil {
				t.Fatal(err)
			}
		}
		got, _, err := s.CallerCountsContext(t.Context(), r, 0)
		if err != nil || !maps.Equal(got, want) || s.window.index.dirty == sorted {
			t.Fatalf("sorted=%t counts=%v dirty=%t err=%v", sorted, got, s.window.index.dirty, err)
		}
	}
}

func TestCallerCountsContextSparseRange(t *testing.T) {
	s := NewRequestStatistics()
	const day = 24 * time.Hour
	base := time.Now().UTC().Truncate(day).Add(-1000 * day)
	for _, at := range []time.Time{base, base.Add(day), base.Add(365 * day), base.Add(700 * day)} {
		s.Record(t.Context(), coreusage.Record{APIKey: "example", RequestedAt: at})
	}
	counts, _, err := s.CallerCountsContext(t.Context(), TimeRange{From: base.Add(time.Hour), To: base.Add(700 * day)}, 0)
	if err != nil || counts["example"] != 2 {
		t.Fatalf("sparse counts=%v err=%v", counts, err)
	}
}
