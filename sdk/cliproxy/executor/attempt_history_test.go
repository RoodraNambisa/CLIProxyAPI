package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

const (
	attemptIndexA = "00001234abcdef56"
	attemptIndexB = "abcdef0123456789"
)

func bindHistoryAttempt(ctx context.Context, d *RequestExecutionDiagnostics, slot *AuthRequestSlot, id string) context.Context {
	slot.SetDiagnostics(d)
	slot.BindCredential(&attemptTestReservation{}, id)
	return WithUpstreamAttemptSlot(WithRequestExecutionDiagnostics(ctx, d), slot)
}

func TestAttemptHistoryDispatchBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
		local := bindHistoryAttempt(t.Context(), d, slot, "unused")
		for _, ctx := range []context.Context{nil, t.Context(), WithUpstreamAttempt(t.Context()), local} {
			if h := FinishUpstreamUsage(ctx, attemptIndexB, true, 503, 0, ""); h != nil {
				t.Fatal("unobserved call created history")
			}
		}
		slot.Release()
		first := bindHistoryAttempt(t.Context(), d, slot, "a")
		slot.CommitAtSelection()
		time.Sleep(4 * time.Second)
		MarkUpstreamAttempt(local)
		if h := FinishUpstreamUsage(first, attemptIndexA, false, 200, 0, ""); h != nil || d.Snapshot().Attempts != 0 {
			t.Fatal("capacity accounting or released reservation counted as dispatch")
		}
		MarkUpstreamAttempt(first)
		time.Sleep(13 * time.Millisecond)
		slot.Commit()
		MarkUpstreamAttempt(first)
		time.Sleep(7 * time.Millisecond)
		if h := FinishUpstreamUsage(first, attemptIndexA, true, 503, 503, ""); h != nil || d.trace.history != nil {
			t.Fatal("first dispatch created history")
		}
		time.Sleep(2 * time.Minute)
		// An early failure and a later reporter can enrich the same dispatch.
		FinishUpstreamUsage(first, attemptIndexA, true, 503, 200, "storage_server_busy")
		skipped := bindHistoryAttempt(t.Context(), d, slot, "skipped")
		FinishUpstreamUsage(skipped, attemptIndexB, true, 500, 0, "")
		second := bindHistoryAttempt(t.Context(), d, slot, "b")
		time.Sleep(time.Second)
		slot.Commit()
		time.Sleep(5 * time.Millisecond)
		if h := FinishUpstreamUsage(first, attemptIndexA, true, 429, 0, "rate_limit_exceeded"); h != nil {
			t.Fatal("superseded context obtained a newer history")
		}
		h := FinishUpstreamUsage(second, attemptIndexB, false, 200, 0, "")
		firstDetail, secondDetail := h.At(0), h.At(1)
		if h.Len() != 2 || firstDetail.Number != 1 || firstDetail.AuthIndex != attemptIndexA ||
			firstDetail.DurationMS == nil || *firstDetail.DurationMS != 20 || firstDetail.Outcome != "failed" ||
			firstDetail.StatusCode != 503 || firstDetail.UpstreamStatusCode != 200 || firstDetail.ErrorCode != "storage_server_busy" {
			t.Fatalf("first dispatch = %+v", firstDetail)
		}
		if secondDetail.Number != 2 || secondDetail.AuthIndex != attemptIndexB || secondDetail.Outcome != "success" ||
			secondDetail.DurationMS == nil || *secondDetail.DurationMS != 5 || secondDetail.StatusCode != 200 ||
			secondDetail.UpstreamStatusCode != 0 || secondDetail.ErrorCode != "" {
			t.Fatalf("second dispatch = %+v", secondDetail)
		}
		if got := d.Snapshot(); got.Attempts != 2 || got.CredentialSwitches != 1 {
			t.Fatalf("dispatch counts = %+v", got)
		}
		if again := FinishUpstreamUsage(second, attemptIndexA, true, 502, 0, ""); again != h {
			t.Fatal("duplicate completion replaced a frozen result")
		}
	})
}

func TestAttemptHistoryMissingAndSubMillisecondEvidence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
		first := bindHistoryAttempt(t.Context(), d, slot, "synthetic")
		MarkUpstreamAttempt(first)
		time.Sleep(30 * time.Second)
		second := bindHistoryAttempt(t.Context(), d, slot, "synthetic")
		MarkUpstreamAttempt(second)
		if h := FinishUpstreamUsage(first, attemptIndexA, true, 503, 0, ""); h != nil {
			t.Fatal("late report changed an abandoned dispatch")
		}
		time.Sleep(50 * time.Microsecond)
		h := FinishUpstreamUsage(second, attemptIndexA, false, 0, 0, "")
		if h.Len() != 2 || h.At(0) != (AttemptDetail{Number: 1, Outcome: "unknown"}) || h.At(1).StatusCode != 0 {
			t.Fatalf("invented evidence: %+v, %+v", h.At(0), h.At(1))
		}
		if v := h.At(1); v.DurationMS == nil || *v.DurationMS != 0 {
			t.Fatalf("sub-millisecond measurement lost: %+v", v)
		}
		raw, err := json.Marshal(h)
		if err != nil || string(raw) != `[{"number":1,"outcome":"unknown"},{"number":2,"auth_index":"00001234abcdef56","duration_ms":0,"outcome":"success"}]` {
			t.Fatalf("unexpected JSON %s, %v", raw, err)
		}
	})
}

func TestAttemptHistoryBootstrapTimingAndLocalFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
		first := bindHistoryAttempt(t.Context(), d, slot, "a")
		MarkUpstreamAttempt(first)
		time.Sleep(11 * time.Millisecond)
		FinishUpstreamUsage(first, attemptIndexA, true, 500, 200, "server_error")
		next := d.ForBootstrapRetry()
		time.Sleep(time.Minute)
		second := bindHistoryAttempt(t.Context(), next, slot, "b")
		slot.CommitAtSelection()
		time.Sleep(time.Second)
		slot.Commit()
		time.Sleep(7 * time.Millisecond)
		next.SetFailure("upstream", "service_unavailable")
		h := FinishUpstreamUsage(second, attemptIndexB, true, 503, 503, "service_unavailable")
		a, b := h.At(0), h.At(1)
		if a.DurationMS == nil || *a.DurationMS != 11 || a.UpstreamStatusCode != 200 || a.ErrorCode != "server_error" ||
			b.DurationMS == nil || *b.DurationMS != 7 || b.StatusCode != 503 || b.ErrorCode != "service_unavailable" {
			t.Fatalf("dispatch time or cause changed: %+v %+v", a, b)
		}
		time.Sleep(time.Minute)
		local := bindHistoryAttempt(t.Context(), next, slot, "c")
		slot.CommitAtSelection()
		if stage, _, prior := next.FailureForAttempt(local, context.Canceled); stage != "execution" || prior != h {
			t.Fatalf("local cancellation lost prior history or borrowed upstream stage: %s", stage)
		}
		next.SetFailure("selection", "local_rejection")
		if stage, code, _ := next.FailureForAttempt(second, nil); stage != "upstream" || code != "service_unavailable" {
			t.Fatalf("late reporter used another binding's error: %s %s", stage, code)
		}
		if FinishUpstreamUsage(local, "", true, 0, 0, "request_canceled") != nil || next.Snapshot().Attempts != 2 {
			t.Fatal("local rejection added a dispatch")
		}
	})
}

func TestAttemptHistoryUsagePrefersDispatchOverSelection(t *testing.T) {
	for _, committed := range []bool{false, true} {
		d, slot, outcome := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}, &RequestUsageOutcome{}
		ctx := WithRequestUsageOutcome(t.Context(), outcome)
		WithRequestUsageAttempt(bindHistoryAttempt(ctx, d, slot, "a"))
		slot.Commit()
		got := ""
		outcome.StageFailure(func() { got += "a" })
		_, b := WithRequestUsageAttempt(bindHistoryAttempt(ctx, d, slot, "b"))
		slot.CommitAtSelection()
		want := "a"
		if committed {
			slot.Commit()
			want = "b"
		}
		outcome.StageFailureForAttempt(b, func() { got += "b" })
		outcome.FinalizeFailure()
		outcome.FinalizeFailure()
		if got != want {
			t.Fatalf("explicit commit=%v: published %q, want %q", committed, got, want)
		}
	}
}

func TestAttemptHistoryBoundedAndFrozen(t *testing.T) {
	d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
	var early, last *AttemptHistory
	for i := 1; i <= 43; i++ {
		ctx := bindHistoryAttempt(t.Context(), d, slot, []string{"a", "b"}[i%2])
		MarkUpstreamAttempt(ctx)
		if i == 31 || i == 36 {
			continue
		}
		last = FinishUpstreamUsage(ctx, []string{attemptIndexA, attemptIndexB}[i%2], true, 400+i, 400+i, "untrusted")
		if i == 2 {
			early = last
		}
		if i >= 2 && (last.Len() != min(16, i) || int(last.At(last.Len()-1).Number) != i) {
			t.Fatalf("attempt %d: invalid length or last number", i)
		}
	}
	if got := d.Snapshot(); got.Attempts != 43 || got.CredentialSwitches != 42 {
		t.Fatalf("retention truncated counters: %+v", got)
	}
	if early.Len() != 2 || early.At(1).StatusCode != 402 || early.At(1).Number != 2 {
		t.Fatal("later attempts mutated a frozen prefix")
	}
	for i := range last.Len() {
		want := i + 28
		if i == 0 {
			want = 1
		}
		v := last.At(i)
		if int(v.Number) != want {
			t.Fatalf("position %d: got %d, want %d", i, v.Number, want)
		}
		if want == 31 || want == 36 {
			if v.Outcome != "unknown" || v.DurationMS != nil {
				t.Fatalf("missing dispatch %d acquired evidence", want)
			}
		} else if v.StatusCode != 400+want || v.ErrorCode != fmt.Sprintf("http_%d", 400+want) || v.UpstreamStatusCode != 0 {
			t.Fatalf("position %d: %+v", i, v)
		}
	}
	raw, err := json.Marshal(last)
	var restored *AttemptHistory
	if err != nil || json.Unmarshal(raw, &restored) != nil || !reflect.DeepEqual(last, restored) {
		t.Fatalf("round trip lost data: %s, %v", raw, err)
	}
	detail := last.At(0)
	*detail.DurationMS = -1
	detail.AuthIndex = ""
	if *last.At(0).DurationMS < 0 || last.At(0).AuthIndex == "" || last.At(-1) != (AttemptDetail{}) || last.At(last.Len()) != (AttemptDetail{}) {
		t.Fatal("At exposed mutable storage or returned data out of bounds")
	}
	if err := json.Unmarshal([]byte(`[{"number":1},{"number":2}]`), last); err != nil || !reflect.DeepEqual(last, restored) {
		t.Fatal("JSON decoding replaced shared history")
	}
}

func TestAttemptHistoryImportBoundsAndSanitization(t *testing.T) {
	type record struct {
		Tokens  int             `json:"tokens"`
		History *AttemptHistory `json:"attempt_details,omitempty"`
	}
	overlong := make([]string, 17)
	for i := range overlong {
		overlong[i] = fmt.Sprintf(`{"number":%d}`, i+1)
	}
	for _, payload := range []string{
		`null`, `false`, `"invalid"`, `{}`, `[]`, `[{}]`, `[{"number":1}]`,
		`[{"number":1},null]`, `[{"number":2},{"number":3}]`, `[{"number":1},{"number":1}]`,
		`[{"number":1},{"number":65536}]`, `[{"number":1},{"number":2.5}]`,
		`[` + strings.Join(overlong, ",") + `]`, `[{"number":1},{"number":2,"data":"` + strings.Repeat("x", 9000) + `"}]`,
	} {
		var r record
		err := json.Unmarshal([]byte(`{"attempt_details":`+payload+`,"tokens":14}`), &r)
		if err != nil || r.Tokens != 14 || r.History.Len() != 0 || r.History.At(0) != (AttemptDetail{}) {
			t.Fatalf("invalid history of %d bytes affected the enclosing record: %+v, %v", len(payload), r, err)
		}
	}
	var old record
	if err := json.Unmarshal([]byte(`{"tokens":15}`), &old); err != nil || old.History != nil || old.Tokens != 15 {
		t.Fatal("old usage record changed")
	}
	raw := `[
		{"number":1,"auth_index":"abcDEF0123456789","duration_ms":-1,"outcome":"failed","error_code":"private_file.json","status_code":503,"upstream_status_code":503,"message":"private"},
		{"number":2,"auth_index":"identity@example.invalid","outcome":"private","status_code":-1,"upstream_status_code":600,"error_code":"private"},
		{"number":3,"auth_index":"abcdef0123456789","duration_ms":0,"outcome":"failed","status_code":429,"upstream_status_code":200,"error_code":"rate_limit_exceeded","headers":{"X-Synthetic":"private"}},
		{"number":4,"auth_index":"synthetic-key-01","duration_ms":1,"outcome":"success","status_code":200,"error_code":"request_timeout"}
	]`
	var h AttemptHistory
	if err := json.Unmarshal([]byte(raw), &h); err != nil || h.Len() != 4 {
		t.Fatalf("import failed: %v", err)
	}
	if v := h.At(0); v.AuthIndex != "" || v.DurationMS != nil || v.ErrorCode != "http_503" || v.UpstreamStatusCode != 0 {
		t.Fatalf("unsafe first entry: %+v", v)
	}
	if v := h.At(1); v != (AttemptDetail{Number: 2, Outcome: "unknown"}) {
		t.Fatalf("untrusted fields survived: %+v", v)
	}
	if v := h.At(2); v.AuthIndex != attemptIndexB || v.ErrorCode != "rate_limit_exceeded" || v.StatusCode != 429 || v.UpstreamStatusCode != 200 {
		t.Fatalf("lost safe fields: %+v", v)
	}
	if v := h.At(3); v.ErrorCode != "" || v.AuthIndex != "" {
		t.Fatalf("unexpected success evidence: %+v", v)
	}
	wire, err := json.Marshal(h)
	if err != nil || strings.Contains(string(wire), "private") || strings.Contains(string(wire), "example.invalid") {
		t.Fatalf("untrusted import escaped: %s, %v", wire, err)
	}
}

func TestAttemptHistoryJSONMatchesSafeDetails(t *testing.T) {
	d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
	var h *AttemptHistory
	for i, tc := range []struct {
		index, code      string
		status, upstream int
	}{
		{"synthetic-id", "private@example.invalid", 0, 0},
		{"0123456789ABCDEF", "secret-token", 503, 503},
		{"a/b/private.json", "not_allowed", 1000, -1},
		{attemptIndexA, "reasoning_deadline_exceeded", 408, 200},
		{attemptIndexB, "http_401", 429, 200},
	} {
		ctx := bindHistoryAttempt(t.Context(), d, slot, "private-identity")
		MarkUpstreamAttempt(ctx)
		h = FinishUpstreamUsage(ctx, tc.index, true, tc.status, tc.upstream, tc.code)
		if i == 0 && d.trace.first.index != ([16]byte{}) {
			t.Fatal("first dispatch retained an invalid index")
		}
	}
	if h.At(0).ErrorCode != "request_failed" || h.At(1).ErrorCode != "http_503" ||
		h.At(2).StatusCode != 0 || h.At(2).UpstreamStatusCode != 0 || h.At(2).AuthIndex != "" ||
		h.At(3).ErrorCode != "reasoning_deadline_exceeded" || h.At(4).ErrorCode != "http_429" {
		t.Fatal("unsafe or inconsistent dispatch evidence")
	}
	details := make([]AttemptDetail, h.Len())
	for i := range details {
		details[i] = h.At(i)
	}
	want, err := json.Marshal(details)
	got, errGot := json.Marshal(h)
	if err != nil || errGot != nil || string(got) != string(want) || strings.Contains(string(got), "private") {
		t.Fatalf("history differs from its safe details: %s, want %s", got, want)
	}
}

func TestAttemptHistoryBootstrapSteerAndLateReports(t *testing.T) {
	d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
	first := bindHistoryAttempt(t.Context(), d, slot, "a")
	MarkUpstreamAttempt(first)
	FinishUpstreamUsage(first, attemptIndexA, true, 503, 0, "")
	round := d.ForBootstrapRetry()
	FinishUpstreamUsage(first, attemptIndexA, true, 503, 200, "server_error")
	second := bindHistoryAttempt(t.Context(), round, slot, "b")
	MarkUpstreamAttempt(second)
	steer := &RequestExecutionDiagnostics{}
	steer.beginAttempt("").markUpstreamCommitted(false, true)
	for _, detached := range []*RequestExecutionDiagnostics{steer, nil} {
		ctx := WithRequestExecutionDiagnostics(second, detached)
		if h := FinishUpstreamUsage(ctx, attemptIndexA, true, 401, 0, ""); h != nil {
			t.Fatal("successor inherited parent history")
		}
	}
	h := FinishUpstreamUsage(second, attemptIndexB, true, 502, 0, "")
	if h.Len() != 2 || h.At(0).UpstreamStatusCode != 0 || h.At(0).ErrorCode != "http_503" || h.At(1).StatusCode != 502 {
		t.Fatalf("bootstrap or steer state leaked: %+v, %+v", h.At(0), h.At(1))
	}
	next := round.ForBootstrapRetry()
	newer := FinishUpstreamUsage(second, attemptIndexB, true, 502, 200, "server_error")
	if newer == h || newer.At(1).ErrorCode != "server_error" || h.At(1).ErrorCode != "http_502" {
		t.Fatal("supplementing a failure mutated its first snapshot")
	}
	third := bindHistoryAttempt(t.Context(), next, slot, "b")
	MarkUpstreamAttempt(third)
	final := FinishUpstreamUsage(third, attemptIndexB, false, 0, 0, "")
	if final.Len() != 3 || final.At(1).ErrorCode != "http_502" || final.At(2).StatusCode != 0 || next.Snapshot().CredentialSwitches != 1 {
		t.Fatal("late bootstrap completion leaked into the new round")
	}
}

func TestAttemptHistoryConcurrentCallbacks(t *testing.T) {
	d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
	first := bindHistoryAttempt(t.Context(), d, slot, "a")
	MarkUpstreamAttempt(first)
	FinishUpstreamUsage(first, attemptIndexA, true, 503, 0, "")
	second := bindHistoryAttempt(t.Context(), d, slot, "b")
	MarkUpstreamAttempt(second)
	frozen := FinishUpstreamUsage(second, attemptIndexB, true, 429, 0, "")
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 30 {
				MarkUpstreamAttempt(first)
				FinishUpstreamUsage(first, attemptIndexA, true, 500, 0, "")
				FinishUpstreamUsage(second, attemptIndexB, true, 429, 200, "rate_limit_exceeded")
				_ = d.ForBootstrapRetry()
				_ = d.Snapshot()
				if _, err := json.Marshal(frozen); err != nil || frozen.At(1).ErrorCode != "http_429" {
					t.Error("concurrent callback changed a published snapshot")
				}
			}
		})
	}
	third := bindHistoryAttempt(t.Context(), d, slot, "b")
	MarkUpstreamAttempt(third)
	h := FinishUpstreamUsage(third, attemptIndexB, false, 200, 0, "")
	wg.Wait()
	if h.Len() != 3 || h.At(0).StatusCode != 503 || h.At(1).StatusCode != 429 || h.At(2).StatusCode != 200 || d.Snapshot().Attempts != 3 {
		t.Fatal("concurrent reports affected dispatch attribution")
	}
}

func TestAttemptHistorySaturatedCounter(t *testing.T) {
	d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
	d.counts.attempts = math.MaxUint16 - 1
	ctx := bindHistoryAttempt(t.Context(), d, slot, "a")
	MarkUpstreamAttempt(ctx)
	h := FinishUpstreamUsage(ctx, attemptIndexA, true, 503, 0, "")
	next := bindHistoryAttempt(t.Context(), d, slot, "b")
	MarkUpstreamAttempt(next)
	if h.Len() != 16 || h.At(15).Number != math.MaxUint16 || h.At(1).Number != math.MaxUint16-14 ||
		FinishUpstreamUsage(next, attemptIndexB, false, 200, 0, "") != nil || h.At(15).StatusCode != 503 {
		t.Fatal("saturated dispatch number was reused")
	}
}

func TestAttemptHistorySingleDispatchAllocations(t *testing.T) {
	const runs = 1000
	for _, finish := range []bool{false, true} {
		// Allocate independent request fixtures before measuring. Each
		// transport mark and completion runs for the first time in its context.
		contexts := make([]context.Context, runs+1)
		for i := range contexts {
			contexts[i] = bindHistoryAttempt(t.Context(), &RequestExecutionDiagnostics{}, &AuthRequestSlot{}, "a")
		}
		i := 0
		allocations := testing.AllocsPerRun(runs, func() {
			ctx := contexts[i]
			i++
			MarkUpstreamAttempt(ctx)
			if finish && FinishUpstreamUsage(ctx, attemptIndexA, false, 200, 0, "") != nil {
				t.Fatal("single dispatch allocated a history")
			}
		})
		if allocations != 0 {
			t.Fatalf("finish=%t: dispatch allocated %v times", finish, allocations)
		}
	}
}

func BenchmarkAttemptHistory(b *testing.B) {
	for _, tc := range []struct {
		name     string
		attempts int
		finish   bool
	}{
		{"SingleSkipFinish", 1, false},
		{"SingleWithFinish", 1, true},
		{"SingleFailure", 1, true},
		{"Retry", 2, true},
		{"Capped", 20, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
				for i := range tc.attempts {
					ctx := bindHistoryAttempt(b.Context(), d, slot, "a")
					MarkUpstreamAttempt(ctx)
					if i+1 < tc.attempts || tc.name == "SingleFailure" {
						FinishUpstreamUsage(ctx, attemptIndexA, true, 503, 0, "server_error")
					} else if tc.finish {
						FinishUpstreamUsage(ctx, attemptIndexA, false, 200, 0, "")
					}
				}
			}
		})
	}
}

func BenchmarkAttemptHistoryJSON(b *testing.B) {
	for _, n := range []int{2, maxAttemptDetails} {
		d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
		var h *AttemptHistory
		for range n {
			ctx := bindHistoryAttempt(b.Context(), d, slot, "a")
			MarkUpstreamAttempt(ctx)
			h = FinishUpstreamUsage(ctx, attemptIndexA, true, 503, 200, "")
		}
		raw, err := json.Marshal(h)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("Marshal/%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := json.Marshal(h); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("Unmarshal/%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var restored AttemptHistory
				if err := json.Unmarshal(raw, &restored); err != nil || restored.Len() != n {
					b.Fatalf("failed to restore %d attempts: %v", n, err)
				}
			}
		})
	}
}
