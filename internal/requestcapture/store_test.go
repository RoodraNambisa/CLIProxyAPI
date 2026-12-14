package requestcapture

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

var (
	testKey  = strings.Repeat("df", 32)
	otherKey = strings.Repeat("72", 32)
	jsonH    = http.Header{"Content-Type": {"application/json"}}
	sseH     = http.Header{"Content-Type": {"text/event-stream; charset=UTF-8"}}
	allParts = []string{"client.request.body", "client.request.headers", "client.response.body", "client.response.headers", "upstream.request.body", "upstream.request.headers", "upstream.response.body", "upstream.response.headers"}
)

func sessionFor(t testing.TB, opts Options) *Session {
	t.Helper()
	b := new(Store)
	s, err := b.Start(testKey, opts, config.RequestCapturePolicy{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return s
}

func seedFor(id string) Seed {
	return Seed{Path: "/v1/responses", Method: "POST", Model: "client", RequestID: id}
}

func settled(t testing.TB, s *Session, id string) Detail {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		d, err := s.Detail(id)
		if err != nil {
			t.Fatal(err)
		}
		if !d.Record.Processing {
			return d
		}
		if time.Now().After(deadline) {
			t.Fatal("processing failed to settle")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPolicyAndOwnership(t *testing.T) {
	b := new(Store)
	defer b.Close()
	var c config.RequestCapturePolicy
	id, current := b.Current("")
	if id == "" || current != nil || b.Active() != nil || b.budget.Load() != 0 {
		t.Fatal("unexpected active session")
	}
	for _, key := range []string{"", strings.Repeat("g", 64), "admin"} {
		if _, err := b.Start(key, Options{}, c); !errors.Is(err, ErrForbidden) {
			t.Fatalf("key accepted %v", err)
		}
	}
	denied := false
	if _, err := b.Start(testKey, Options{}, config.RequestCapturePolicy{Allowed: &denied}); !errors.Is(err, ErrForbidden) {
		t.Fatal(err)
	}
	for _, o := range []Options{
		{Duration: 901}, {Duration: -1}, {Retention: 1801}, {Mode: "never"}, {Limits: Limits{Records: 101}}, {Limits: Limits{MemoryMiB: 1025}}, {Limits: Limits{InFlight: -1}},
		{Parts: []string{"other.request.body"}}, {Filters: Filters{Paths: []string{"/oauth?key=demo"}}}, {Filters: Filters{Keys: []string{"sk-do-not-accept"}}}, {Filters: Filters{Outcome: "maybe"}},
	} {
		if _, err := b.Start(testKey, o, c); !errors.Is(err, ErrInvalid) {
			t.Errorf("accepted %+v: %v", o, err)
		}
	}
	s, err := b.Start(testKey, Options{}, c)
	if err != nil {
		t.Fatal(err)
	}
	info := s.Info(testKey)
	if info.Records != 100 || info.MemoryMiB != 1024 || info.RecordKiB != 0 || info.InFlight != 0 || !info.Owned || info.Retained != 0 || info.Mode != "next" || !info.Running || info.Retention != 600 || info.Expires.Sub(info.Started) != 300*time.Second {
		t.Fatalf("bad defaults: %+v", info)
	}
	if _, err = b.Start(otherKey, Options{}, c); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if _, err = b.Lookup(s.id, otherKey); !errors.Is(err, ErrForbidden) {
		t.Fatal(err)
	}
	if err = b.Destroy(s.id, otherKey, false); !errors.Is(err, ErrForbidden) {
		t.Fatal(err)
	}
	if _, pub := b.Current(otherKey); pub.Owned {
		t.Fatal("revealed owner")
	}
	if err = b.Destroy(s.id, otherKey, true); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Lookup(s.id, testKey); !errors.Is(err, ErrGone) {
		t.Fatal(err)
	}
	c.MaxRecordKiB = 512
	c.MaxInFlight = 58
	c.MaxDurationSeconds = 100
	c.MaxMemoryMiB = 22
	s, err = b.Start(testKey, Options{}, c)
	if err != nil || s.duration != 100 || s.limits.InFlight != 58 || s.limits.RecordKiB != 512 || s.limits.MemoryMiB != 22 {
		t.Fatalf("failed to clamp %v", err)
	}
	if next, _ := b.Current(testKey); next != id {
		t.Fatal("unexpected instance change")
	}
	b.Close()
	if _, err = b.Start(testKey, Options{}, c); !errors.Is(err, ErrForbidden) {
		t.Fatal(err)
	}
}

func TestExpiryStopClearAndLateCallbacks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := sessionFor(t, Options{Mode: "continuous", Duration: 2, Retention: 1, Parts: allParts, StreamEvents: true})
		r := s.Begin(seedFor("original"))
		r.ClientRequest(jsonH, []byte(`{"input":"old"}`))
		r.ClientStart(sseH, 200)
		r.ClientWrite([]byte("data: {\"type\":\"delta\"}\n\n"))
		synctest.Wait()
		if d, err := s.Detail(r.id); err != nil || len(d.Events) == 0 || d.Record.State != "streaming" {
			t.Fatalf("in-flight unavailable %v %+v", err, d)
		}
		s.Clear()
		r.ClientWrite([]byte("data: {\"type\":\"late\"}\n\n"))
		r.Finish(200, "")
		if v, err := s.List(Query{}); err != nil || v.Total > 0 || s.store.budget.Load() != 0 {
			t.Fatalf("leaked after clear %v %+v", err, v)
		}
		active := s.Begin(seedFor("active"))
		active.ClientStart(sseH, 200)
		active.ClientWrite([]byte("data: {\"unfinished\":"))
		done := s.Begin(seedFor("done"))
		done.Finish(200, "")
		time.Sleep(time.Second)
		synctest.Wait()
		if _, err := s.Detail(done.id); !errors.Is(err, ErrGone) {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if s.store.Active() != nil || s.Begin(seedFor("late")) != nil {
			t.Fatal("late capture")
		}
		active.Finish(200, "")
		d, err := s.Detail(active.id)
		if err != nil || d.Record.State != "stopped" || !d.Record.Truncated {
			t.Fatalf("wrong stop %v %+v", err, d.Record)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if s.store.current != nil || s.store.budget.Load() != 0 {
			t.Fatal("maintenance did not free storage")
		}
	})
}

func TestFirstMatchAndFinalOutcome(t *testing.T) {
	for _, outcome := range []string{"any", "failed", "retried"} {
		t.Run(outcome, func(t *testing.T) {
			s := sessionFor(t, Options{Filters: Filters{Outcome: outcome, Paths: []string{"/v1/responses"}, Keys: []string{strings.Repeat("b", 32)}, ClientModels: []string{"client"}, Credentials: []string{"one"}, UpstreamModels: []string{"routing"}}})
			seed := seedFor("id")
			if s.Begin(seed) != nil {
				t.Fatal("wrong key")
			}
			seed.KeyID = strings.Repeat("b", 32)
			other := seed
			other.Model = "unmatched"
			if s.Begin(other) != nil || s.Accepts("/admin", seed.KeyID) {
				t.Fatal("early filter")
			}
			unselected := s.Begin(seed)
			_, d := WithAttempt(WithRecord(t.Context(), unselected), "two", "test", "routing")
			d.End(nil)
			unselected.Finish(401, "")
			candidate := s.Begin(seed)
			ctx := WithRecord(t.Context(), candidate)
			_, d = WithAttempt(ctx, "one", "test", "routing")
			d.End(nil)
			got, _ := s.List(Query{})
			if outcome == "any" {
				if got.Total != 1 || s.Begin(seed) != nil {
					t.Fatal("next must already be locked")
				}
			} else {
				if got.Total != 0 {
					t.Fatal("outcome not determined yet")
				}
				if _, err := s.Detail(candidate.id); !errors.Is(err, ErrGone) {
					t.Fatal("premature disclosure")
				}
				candidate.Finish(200, "")
				if s.store.Active() == nil {
					t.Fatal("stopped on a success")
				}
				candidate = s.Begin(seed)
				ctx = WithRecord(t.Context(), candidate)
				_, d = WithAttempt(ctx, "one", "test", "routing")
				d.End(errors.New("reach synthetic"))
				if outcome == "failed" {
					candidate.Terminal("failed")
				} else {
					_, d = WithAttempt(ctx, "one", "test", "routing")
					d.End(nil)
				}
			}
			candidate.Finish(200, "")
			v, _ := s.List(Query{})
			if v.Total != 1 || s.store.Active() != nil || v.Items[0].ID != candidate.id || len(s.byID) != 1 {
				t.Fatalf("wrong match: %+v", v)
			}
		})
	}
}

func TestContinuousRetentionAndRequestIndex(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Limits: Limits{Records: 3}})
	for i := 0; i < 10; i++ {
		r := s.Begin(seedFor(fmt.Sprint(i % 2)))
		r.ClientRequest(jsonH, []byte(`{"input":"test"}`))
		r.Finish([]int{200, 503}[i%2], "")
	}
	a, _ := s.List(Query{RequestID: "1", Limit: 1, Offset: 1})
	b, _ := s.List(Query{Search: "CLIENT", Failed: true})
	if a.Total != 2 || len(a.Items) != 1 || a.Items[0].ID != "8" || b.Total != 2 || len(s.byID) != 3 || len(s.byRequest["0"]) != 1 {
		t.Fatalf("index left stale rows: %+v %+v", a, b)
	}
	if d, err := s.Detail("10"); err != nil || len(d.Parts) != 0 {
		t.Fatal("metadata mode saved content", err, d)
	}
	if _, err := s.Detail("7"); !errors.Is(err, ErrGone) {
		t.Fatal("retained past count")
	}
	s.Stop()
	s.Clear()
	s.Stop()
	if s.store.Active() != nil || s.store.budget.Load() != 0 || len(s.byRequest) != 0 {
		t.Fatal("clear resumed or leaked records")
	}
}

func TestNextAtomicConcurrent(t *testing.T) {
	s := sessionFor(t, Options{})
	var win atomic.Int64
	var wg sync.WaitGroup
	for i := range 500 {
		wg.Go(func() {
			r := s.Begin(seedFor(fmt.Sprint(i)))
			if r != nil {
				win.Add(1)
				r.Finish(200, "")
			}
		})
	}
	wg.Wait()
	if win.Load() != 1 || s.finished.Len() != 1 {
		t.Fatalf("winners %d", win.Load())
	}
}

func TestInFlightAndConcurrentReaders(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Parts: allParts, StreamEvents: true})
	var pending []*Record
	for i := range 500 {
		pending = append(pending, s.Begin(seedFor(fmt.Sprint(i))))
	}
	if st := s.Info(testKey); st.Active != 500 || st.Dropped > 0 {
		t.Fatalf("policy dropped active requests: %+v", st)
	}
	var wg sync.WaitGroup
	for i, r := range pending {
		wg.Go(func() {
			r.ClientRequest(jsonH, []byte(`{"input":"one","token":"forbidden"}`))
			ctx, d := WithAttempt(WithRecord(context.Background(), r), "idx", "codex", "m")
			w := OpenSend(ctx, "HTTP", jsonH, []byte(`{"input":"two"}`))
			w.Response(200, sseH)
			r.ClientStart(sseH, 200)
			for range 5 {
				b := []byte("data: {\"type\":\"msg\"}\n\n")
				w.Write(b)
				r.ClientWrite(b)
			}
			w.Finish(nil)
			d.End(nil)
			r.Finish(200, "")
		})
		if i%8 == 0 {
			wg.Go(func() {
				v, _ := s.List(Query{Limit: 2})
				for _, row := range v.Items {
					d, e := s.Detail(row.ID)
					if e == nil {
						for _, part := range d.Parts {
							page, _ := s.Read(row.ID, part.ID, 0, 100)
							page.Release()
						}
					}
				}
			})
		}
	}
	wg.Wait()
	if st := s.Info(testKey); st.Active > 0 || st.Completed != 100 || st.Retained > 1<<30 {
		t.Fatal(st)
	}
	s.Clear()
	for until := time.Now().Add(time.Second); s.store.budget.Load() != 0; {
		if time.Now().After(until) {
			t.Fatal("leaked memory", s.store.budget.Load())
		}
		time.Sleep(time.Millisecond)
	}
	s2 := sessionFor(t, Options{Mode: "continuous", Limits: Limits{InFlight: 1}})
	r := s2.Begin(seedFor("a"))
	if s2.Begin(seedFor("b")) != nil || s2.Info(testKey).Dropped != 1 {
		t.Fatal("extra admission")
	}
	r.Finish(200, "")
	if s2.Begin(seedFor("c")) == nil {
		t.Fatal("slot was not released")
	}
}

func TestCaptureHeadersAndMetadata(t *testing.T) {
	s := sessionFor(t, Options{Mode: "continuous", Parts: allParts})
	r := s.Begin(seedFor("309abfe7-9b4c-40fe-9447-7486ace5cbf0"))
	h := http.Header{"Authorization": {"Bearer forbidden"}, "Cookie": {"forbidden"}, "X-CPA-Capture-Key": {"forbidden"}, "X-Request-Id": {"public"}}
	r.ClientRequest(h, []byte(`{"input":"safe","authorization":"forbidden"}`))
	r.Finish(200, "")
	d := settled(t, s, r.id)
	safe, _ := json.Marshal(d)
	if !strings.Contains(string(safe), "309abfe7-9b4c-40fe-9447-7486ace5cbf0") || strings.Contains(string(safe), "forbidden") {
		t.Fatal("wrong summary")
	}
	for _, part := range d.Parts {
		page, err := s.Read(r.id, part.ID, 0, maxPage)
		defer page.Release()
		if err != nil || strings.Contains(page.Text, "forbidden") {
			t.Fatal("unexpected content")
		}
	}
}

func TestCaptureFastPathMultipleIndependentStores(t *testing.T) {
	before := activeStores.Load()
	var a, b Store
	defer a.Close()
	defer b.Close()
	start := func(store *Store) *Session {
		s, err := store.Start(testKey, Options{Mode: "continuous"}, config.RequestCapturePolicy{})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	left, right := start(&a), start(&b)
	r := right.Begin(seedFor("right"))
	ctx := WithRecord(t.Context(), r)
	left.Stop()
	a.Reset()
	a.Close()
	if activeStores.Load() != before+1 || From(ctx) != r {
		t.Fatal("stopping one instance interfered with another")
	}
	b.Reset()
	right.Stop()
	if activeStores.Load() != before {
		t.Fatal("unbalanced starts and stops")
	}
}
