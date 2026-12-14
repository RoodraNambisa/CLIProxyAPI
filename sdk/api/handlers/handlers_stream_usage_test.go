package handlers

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type bootstrapUsageExecutor struct {
	failOnceStreamExecutor
	steps       []string
	onFirst     func()
	cancel      context.CancelFunc
	late        []func()
	records     []string
	diagnostics core.RequestExecutionDiagnosticsSnapshot
}

func (e *bootstrapUsageExecutor) ExecuteStream(ctx context.Context, _ *auth.Auth, _ core.Request, opts core.Options) (*core.StreamResult, error) {
	e.calls++
	fault := &auth.Error{HTTPStatus: http.StatusServiceUnavailable, Message: "synthetic failure"}
	if e.calls > len(e.steps) {
		return nil, fault
	}
	step := e.steps[e.calls-1]
	if step == "local" {
		return nil, fault
	}
	attempt := core.RequestUsageAttemptFromContext(ctx)
	var localErr error
	switch step {
	case "reported-local":
		localErr = &auth.Error{HTTPStatus: http.StatusBadGateway, Message: "local rejection"}
	case "cancel-local", "late-cancel-local":
		localErr = context.Canceled
	default:
		core.MarkUpstreamAttempt(ctx)
	}
	if e.calls == 1 && e.onFirst != nil {
		e.onFirst()
	}
	if step == "late" || step == "late-control" {
		opts.ExecutionDiagnostics.SetFailure("upstream", "early_failure")
	}
	report := func() {
		snapshot := opts.ExecutionDiagnostics.Snapshot()
		publish := func() {
			e.records = append(e.records, step)
			e.diagnostics = snapshot
		}
		if step == "success" {
			opts.UsageOutcome.PublishSuccessForAttempt(attempt, publish)
		} else if localErr != nil {
			opts.UsageOutcome.StageExecutionFailure(ctx, attempt, localErr, publish)
		} else {
			opts.UsageOutcome.StageFailureForAttempt(attempt, publish)
		}
	}
	chunks := make(chan core.StreamChunk, 2)
	defer close(chunks)
	switch step {
	case "reported-local", "cancel-local":
		report()
		return nil, localErr
	case "late-cancel-local":
		e.late = append(e.late, report)
		return nil, localErr
	case "success":
		report()
		chunks <- core.StreamChunk{Payload: []byte("data: ok\n\n")}
	case "cancel":
		e.late = append(e.late, report)
		e.cancel()
	case "setup":
		report()
		return nil, fault
	default:
		if step == "control" || step == "late-control" {
			chunks <- core.StreamChunk{Payload: []byte("event: pending\n\n")}
		}
		if step == "late" || step == "late-control" {
			e.late = append(e.late, report)
		} else {
			report()
		}
		chunks <- core.StreamChunk{Err: fault}
	}
	return &core.StreamResult{Chunks: chunks}, nil
}

func TestHandlerStreamSharedBudgetIsolation(t *testing.T) {
	m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
	m.SetConfig(&config.Config{NoCooldownStatusCodes: []int{503}})
	m.SetRetryConfig(0, 0, 0)
	ctx, cancel := context.WithTimeout(m.WithRequestRetryBudget(t.Context(), 1), 10*time.Second)
	defer cancel()
	exec := &bootstrapUsageExecutor{steps: []string{"control", "success", "success"}}
	m.RegisterExecutor(exec)
	const model = "synthetic-sibling-streams"
	for _, id := range []string{"stream-a", "stream-b"} {
		a := &auth.Auth{ID: id, Provider: exec.Identifier(), Status: auth.StatusActive}
		if _, err := m.Register(auth.WithSkipPersist(ctx), a); err != nil {
			t.Fatal(err)
		}
		registry.GetGlobalRegistry().RegisterClient(id, a.Provider, []*registry.ModelInfo{{ID: model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
	h := NewBaseAPIHandlers(&config.SDKConfig{Streaming: config.StreamingConfig{BootstrapRetries: 1}}, m)
	run := func(id string) {
		data, _, errs := h.ExecuteStreamWithAuthManager(WithPinnedAuthID(ctx, id), "openai", model, []byte(`{}`), "")
		if data != nil {
			for range data {
			}
		}
		for err := range errs {
			if err != nil {
				t.Errorf("%s: %v", id, err.Error)
			}
		}
	}
	// Complete B after A has dispatched but before A emits its error.
	var b core.RequestExecutionDiagnosticsSnapshot
	exec.onFirst = func() {
		var sibling sync.WaitGroup
		sibling.Go(func() { run("stream-b") })
		sibling.Wait()
		b = exec.diagnostics
	}
	run("stream-a")
	a := exec.diagnostics
	if ctx.Err() != nil || len(exec.records) != 2 || b.Attempts != 1 || b.CredentialSwitches != 0 ||
		a.Attempts != 2 || a.CredentialSwitches != 0 || auth.ConsumeRequestRetryBudget(ctx) {
		t.Fatalf("shared count or per-stream history lost: a=%+v b=%+v records=%v", a, b, exec.records)
	}
}

func TestHandlerStreamUsageSettlement(t *testing.T) {
	for _, tc := range []struct {
		name     string
		steps    []string
		retries  int
		cooldown bool
		switches uint16
	}{
		{"first error", []string{"early"}, 0, false, 0},
		{"failure after return", []string{"late"}, 0, false, 0},
		{"cancel before first chunk", []string{"cancel"}, 1, false, 0},
		{"retry without credential", []string{"control"}, 1, true, 0},
		{"retry setup failure", []string{"control", "setup"}, 1, false, 0},
		{"retry early failure", []string{"control", "early"}, 1, false, 0},
		{"retry late failure", []string{"control", "late"}, 1, false, 0},
		{"late replaced stream", []string{"late-control", "success"}, 1, false, 0},
		{"same credential", []string{"control", "early", "success"}, 2, false, 0},
		{"credential fallback then bootstrap", []string{"early", "control", "success"}, 1, false, 2},
		{"internal late failure", []string{"early", "late"}, 0, true, 1},
		{"retry local rejection", []string{"control", "local"}, 1, false, 0},
		{"reported local rejection", []string{"control", "reported-local"}, 1, false, 0},
		{"late upstream before local rejection", []string{"late-control", "reported-local"}, 1, false, 0},
		{"local cancellation", []string{"control", "cancel-local"}, 1, false, 0},
		{"late local cancellation", []string{"control", "late-cancel-local"}, 1, false, 0},
		{"retry cancel", []string{"control", "cancel"}, 1, false, 0},
		{"late after no credential", []string{"late-control"}, 1, true, 0},
		{"switch credential", []string{"control", "success"}, 1, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			exec := &bootstrapUsageExecutor{steps: tc.steps, cancel: cancel}
			m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
			if !tc.cooldown {
				m.SetConfig(&config.Config{NoCooldownStatusCodes: []int{503}})
			}
			m.SetRetryConfig(0, 0, 0)
			m.RegisterExecutor(exec)
			const model = "synthetic-stream-usage"
			credentials := 1
			if tc.switches > 0 {
				credentials = 2
			}
			for i := range credentials {
				id := fmt.Sprintf("%s-%d", t.Name(), i)
				a := &auth.Auth{ID: id, Provider: exec.Identifier(), Status: auth.StatusActive}
				if _, err := m.Register(auth.WithSkipPersist(ctx), a); err != nil {
					t.Fatal(err)
				}
				registry.GetGlobalRegistry().RegisterClient(id, a.Provider, []*registry.ModelInfo{{ID: model}})
				t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
			}
			h := NewBaseAPIHandlers(&config.SDKConfig{Streaming: config.StreamingConfig{BootstrapRetries: tc.retries}}, m)
			data, _, errs := h.ExecuteStreamWithAuthManager(ctx, "openai", model, []byte(`{}`), "")
			if data != nil {
				for range data {
				}
			}
			var failed bool
			var status int
			for err := range errs {
				if err != nil {
					failed, status = true, err.StatusCode
				}
			}
			// Deliver withheld reports only after both handler channels have closed.
			for _, report := range exec.late {
				report()
			}
			wantAttempts := len(tc.steps)
			want := tc.steps[wantAttempts-1]
			switch want {
			case "local", "reported-local":
				wantAttempts--
				want = tc.steps[wantAttempts-1]
				if status != http.StatusServiceUnavailable {
					t.Fatalf("local failure replaced upstream status: %d", status)
				}
			case "cancel-local", "late-cancel-local":
				wantAttempts--
				if status != 499 {
					t.Fatalf("cancellation status = %d", status)
				}
			}
			if exec.calls != len(tc.steps) || (want != "cancel" && failed != (want != "success")) {
				t.Fatalf("calls = %d, failed = %t, want %v", exec.calls, failed, tc.steps)
			}
			got := exec.diagnostics
			if len(exec.records) != 1 || exec.records[0] != want || int(got.Attempts) != wantAttempts || got.CredentialSwitches != tc.switches {
				t.Fatalf("records = %v, diagnostics = %+v, want [%s], %d attempts, %d switches", exec.records, got, want, wantAttempts, tc.switches)
			}
			if (want == "late" || want == "late-control") && (got.FailureStage != "upstream" || got.ErrorCode != "early_failure") {
				t.Fatalf("early failure diagnostics lost: %+v", got)
			}
		})
	}
}
