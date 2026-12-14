package auth

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestExecutionDiagnosticsManagerRetries(t *testing.T) {
	for _, mode := range []string{"execute", "count", "stream"} {
		for _, tc := range []struct {
			name     string
			backup   bool
			switches uint16
		}{
			{"same-credential-next-round", false, 0},
			{"credential-fallback", true, 1},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				m := NewManager(nil, &FillFirstSelector{}, nil)
				m.SetConfig(&config.Config{NoCooldownStatusCodes: []int{500}})
				m.SetRetryConfig(1, 0, 0)
				const model = "synthetic-dispatch"
				failures := map[string]error{"a": &Error{HTTPStatus: 500, Message: "synthetic failure"}}
				fixture := &authFallbackExecutor{id: "claude", executeErrors: failures, countErrors: failures, streamFirstErrors: failures}
				m.RegisterExecutor(&transportRequestLimitExecutor{ProviderExecutor: fixture})
				registerFallbackAuthForModel(t, m, &Auth{ID: "a", Provider: "claude"}, model)
				if tc.backup {
					registerFallbackAuthForModel(t, m, &Auth{ID: "b", Provider: "claude"}, model)
				}
				d := &core.RequestExecutionDiagnostics{}
				err := runCredentialRetryOperation(t.Context(), m, mode, core.Request{Model: model}, core.Options{ExecutionDiagnostics: d})
				if (err == nil) != tc.backup || (err != nil && statusCodeFromError(err) != 500) {
					t.Fatalf("unexpected execution result: %v", err)
				}
				if got := d.Snapshot(); got.Attempts != 2 || got.CredentialSwitches != tc.switches || got.AuthRequestSlotConsumed {
					t.Fatalf("unexpected unlimited request diagnostics: %+v", got)
				}
			})
		}
	}
}

func TestExecutionDiagnosticsExcludeLocalPreparationAndUnobservedCalls(t *testing.T) {
	for _, mark := range []bool{true, false} {
		m := NewManager(nil, &FillFirstSelector{}, nil)
		fixture := &upstreamPriorityExecutor{
			schedulerProviderTestExecutor: schedulerProviderTestExecutor{provider: "codex"},
			upstream:                      &Error{HTTPStatus: 503, Message: "synthetic failure"}, local: errors.New("local rejection"), mark: mark,
		}
		m.RegisterExecutor(fixture)
		for _, id := range []string{"a-upstream", "b-local"} {
			registerFallbackAuthForModel(t, m, &Auth{ID: id, Provider: "codex"}, "dispatch-preparation")
		}
		d := &core.RequestExecutionDiagnostics{}
		_, err := m.Execute(t.Context(), []string{"codex"}, core.Request{Model: "dispatch-preparation"}, core.Options{ExecutionDiagnostics: d})
		if err == nil || len(fixture.attempts) != 1 || m.RequestExecutionMetrics().UpstreamCommitted != 2 {
			t.Fatalf("legacy selection accounting changed: %v, %+v", err, m.RequestExecutionMetrics())
		}
		want := uint16(0)
		if mark {
			want = 1
		}
		if got := d.Snapshot(); got.Attempts != want || got.CredentialSwitches != 0 {
			t.Fatalf("local preparation counted as dispatch: %+v", got)
		}
	}
}

func TestExecutionDiagnosticsExcludeRefreshButCountReplay(t *testing.T) {
	m, fixture, _, _, model := newAntigravityUnauthorizedFixture(t, false)
	m.RegisterExecutor(&transportRequestLimitExecutor{ProviderExecutor: fixture})
	d := &core.RequestExecutionDiagnostics{}
	_, err := m.Execute(t.Context(), []string{"antigravity"}, core.Request{Model: model}, core.Options{ExecutionDiagnostics: d})
	if err != nil || fixture.refreshCalls != 1 {
		t.Fatalf("synthetic refresh and replay failed: %v, refreshes=%d", err, fixture.refreshCalls)
	}
	if got := d.Snapshot(); got.Attempts != 2 || got.CredentialSwitches != 0 {
		t.Fatalf("unexpected refresh accounting: %+v", got)
	}
}

func TestExecutionDiagnosticsExcludeLocalCapacityRejection(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		m, local, backup, model := newImageCapacityTestManager(t, fallback)
		providers := []string{local.id}
		var want uint16
		if fallback {
			providers = append(providers, backup.id)
			want = 1
		}
		d := &core.RequestExecutionDiagnostics{}
		_, err := m.Execute(t.Context(), providers, core.Request{Model: model}, core.Options{ExecutionDiagnostics: d})
		if (fallback && err != nil) || (!fallback && !core.IsImageExecutionCapacityError(err)) {
			t.Fatalf("unexpected capacity result: %v", err)
		}
		if got := d.Snapshot(); got.Attempts != want || got.CredentialSwitches != 0 || !got.CredentialSelected {
			t.Fatalf("local capacity rejection counted: %+v", got)
		}
	}
}

type bootstrapDiagnosticsExecutor struct {
	*authFallbackExecutor
	diagnostics *core.RequestExecutionDiagnostics
	outcome     *core.RequestUsageOutcome
	calls       int
}

func (e *bootstrapDiagnosticsExecutor) ExecuteStream(ctx context.Context, a *Auth, _ core.Request, opts core.Options) (*core.StreamResult, error) {
	e.diagnostics = core.RequestExecutionDiagnosticsFromContext(ctx)
	e.outcome = core.RequestUsageOutcomeFromContext(ctx)
	chunks := make(chan core.StreamChunk, 3)
	for _, data := range []string{": keep-alive\n\n", "event: pending\nid: 1\n\n"} {
		core.MarkUpstreamAttempt(ctx)
		opts.AuthRequestSlot.Commit()
		chunks <- core.StreamChunk{Payload: []byte(data)}
	}
	e.calls++
	if e.calls <= 2 {
		chunks <- core.StreamChunk{Err: &Error{HTTPStatus: 503, Message: "synthetic bootstrap failure"}}
	} else {
		chunks <- core.StreamChunk{Payload: []byte("data: success\n\n")}
	}
	close(chunks)
	return &core.StreamResult{Headers: http.Header{"X-Auth": {a.ID}}, Chunks: chunks}, nil
}

func TestExecutionDiagnosticsBootstrapCarriesOnlyDispatchHistory(t *testing.T) {
	m := NewManager(nil, &FillFirstSelector{}, nil)
	m.SetConfig(&config.Config{NoCooldownStatusCodes: []int{503}})
	fixture := &bootstrapDiagnosticsExecutor{authFallbackExecutor: &authFallbackExecutor{id: "claude"}}
	m.RegisterExecutor(fixture)
	req := core.Request{Model: "dispatch-bootstrap"}
	for _, id := range []string{"a", "b"} {
		registerFallbackAuthForModel(t, m, &Auth{ID: id, Provider: "claude"}, req.Model)
	}
	ctx := m.WithRequestRetryBudgetForProviders(t.Context(), []string{"claude"}, 2)
	for i, row := range []struct {
		id                 string
		attempts, switches uint16
	}{
		{"a", 1, 0}, {"b", 2, 1}, {"b", 3, 1}, {"a", 1, 0},
	} {
		previous, outcome := fixture.diagnostics, fixture.outcome
		opts := core.Options{Metadata: map[string]any{core.PinnedAuthMetadataKey: row.id}}
		if i == 1 || i == 2 {
			if !ConsumeRequestRetryBudget(ctx) {
				t.Fatal("bootstrap budget unexpectedly exhausted")
			}
			opts.ExecutionDiagnostics = previous.ForBootstrapRetry()
			previous.SetFailure("previous", "late")
		}
		err := runCredentialRetryOperation(ctx, m, "stream", req, opts)
		if (i < 2 && statusCodeFromError(err) != 503) || (i >= 2 && err != nil) {
			t.Fatalf("round %d: unexpected result: %v", i, err)
		}
		if fixture.diagnostics == previous || fixture.outcome == outcome {
			t.Fatal("stream inherited a previous round's mutable state")
		}
		got := fixture.diagnostics.Snapshot()
		if got.Attempts != row.attempts || got.CredentialSwitches != row.switches || got.FailureStage != "" {
			t.Fatalf("round %d: %+v", i, got)
		}
	}
}

func TestExecutionDiagnosticsSharedBudgetDoesNotTransferHistory(t *testing.T) {
	m := NewManager(nil, &FillFirstSelector{}, nil)
	m.SetConfig(&config.Config{NoCooldownStatusCodes: []int{503}})
	fixture := &bootstrapDiagnosticsExecutor{authFallbackExecutor: &authFallbackExecutor{id: "claude"}}
	m.RegisterExecutor(fixture)
	req := core.Request{Model: "synthetic-shared-budget"}
	ctx := m.WithRequestRetryBudget(t.Context(), 1)
	run := func(id string, d *core.RequestExecutionDiagnostics) *core.RequestExecutionDiagnostics {
		t.Helper()
		opts := core.Options{ExecutionDiagnostics: d, Metadata: map[string]any{core.PinnedAuthMetadataKey: id}}
		err := runCredentialRetryOperation(ctx, m, "stream", req, opts)
		if (d == nil && statusCodeFromError(err) != 503) || (d != nil && err != nil) {
			t.Fatalf("%s: unexpected result %v", id, err)
		}
		return fixture.diagnostics
	}
	for _, id := range []string{"a", "b"} {
		registerFallbackAuthForModel(t, m, &Auth{ID: id, Provider: "claude"}, req.Model)
	}
	first := run("a", nil)
	if !ConsumeRequestRetryBudget(ctx) {
		t.Fatal("missing shared retry")
	}
	// A sibling starts between the budget debit and the owning caller's replay.
	if got := run("b", nil).Snapshot(); got.Attempts != 1 || got.CredentialSwitches != 0 || ConsumeRequestRetryBudget(ctx) {
		t.Fatalf("sibling inherited history or replenished the budget: %+v", got)
	}
	if got := run("a", first.ForBootstrapRetry()).Snapshot(); got.Attempts != 2 || got.CredentialSwitches != 0 {
		t.Fatalf("replay lost ownership: %+v", got)
	}
}

// The first attempt deliberately has no usage reporter. The manager must
// capture its typed error before the second credential takes ownership.
type historyFallbackExecutor struct {
	*authFallbackExecutor
	attempts []context.Context
}

func (e *historyFallbackExecutor) Execute(ctx context.Context, auth *Auth, req core.Request, opts core.Options) (core.Response, error) {
	e.attempts = append(e.attempts, ctx)
	return e.authFallbackExecutor.Execute(ctx, auth, req, opts)
}

func (e *historyFallbackExecutor) CountTokens(ctx context.Context, auth *Auth, req core.Request, opts core.Options) (core.Response, error) {
	e.attempts = append(e.attempts, ctx)
	return e.authFallbackExecutor.CountTokens(ctx, auth, req, opts)
}

func (e *historyFallbackExecutor) ExecuteStream(ctx context.Context, auth *Auth, req core.Request, opts core.Options) (*core.StreamResult, error) {
	e.attempts = append(e.attempts, ctx)
	return e.authFallbackExecutor.ExecuteStream(ctx, auth, req, opts)
}

func TestExecutionDiagnosticsAttemptHistoryManagerFallback(t *testing.T) {
	for _, mode := range []string{"execute", "count", "stream"} {
		t.Run(mode, func(t *testing.T) {
			m := NewManager(nil, &FillFirstSelector{}, nil)
			m.SetConfig(&config.Config{NoCooldownStatusCodes: []int{503}})
			const model = "synthetic-dispatch-history"
			failures := map[string]error{"a": &Error{
				HTTPStatus: 503, Code: "private_file.json", Message: "private@example.invalid",
				Diagnostic: &ErrorDiagnostic{HTTPStatus: 200, ResponseBody: "synthetic response"},
			}}
			fixture := &historyFallbackExecutor{authFallbackExecutor: &authFallbackExecutor{
				id: "claude", executeErrors: failures, countErrors: failures, streamFirstErrors: failures,
			}}
			m.RegisterExecutor(&transportRequestLimitExecutor{ProviderExecutor: fixture})
			for _, id := range []string{"a", "b"} {
				registerFallbackAuthForModel(t, m, &Auth{ID: id, Provider: "claude"}, model)
			}
			d := &core.RequestExecutionDiagnostics{}
			err := runCredentialRetryOperation(t.Context(), m, mode, core.Request{Model: model}, core.Options{ExecutionDiagnostics: d})
			if err != nil || len(fixture.attempts) != 2 {
				t.Fatalf("attempts=%d, err=%v", len(fixture.attempts), err)
			}
			if late := core.FinishUpstreamUsage(fixture.attempts[0], stableAuthIndex("id:a"), true, 401, 0, ""); late != nil {
				t.Fatal("late callback received another credential's results")
			}
			h := core.FinishUpstreamUsage(fixture.attempts[1], stableAuthIndex("id:b"), false, 200, 0, "")
			first, second := h.At(0), h.At(1)
			if h.Len() != 2 || first.AuthIndex != stableAuthIndex("id:a") || first.Outcome != "failed" || first.StatusCode != 503 ||
				first.UpstreamStatusCode != 200 || first.ErrorCode != "http_503" || first.DurationMS == nil ||
				second.AuthIndex != stableAuthIndex("id:b") || second.Outcome != "success" || second.StatusCode != 200 {
				t.Fatalf("attempt history = %+v, %+v", first, second)
			}
			if got := d.Snapshot(); got.Attempts != 2 || got.CredentialSwitches != 1 {
				t.Fatalf("dispatch counts = %+v", got)
			}
		})
	}
}

type historyBootstrapExecutor struct {
	*bootstrapDiagnosticsExecutor
	attempt context.Context
}

func (e *historyBootstrapExecutor) ExecuteStream(ctx context.Context, auth *Auth, req core.Request, opts core.Options) (*core.StreamResult, error) {
	e.attempt = ctx
	return e.bootstrapDiagnosticsExecutor.ExecuteStream(ctx, auth, req, opts)
}

func TestExecutionDiagnosticsBootstrapHistoryIsolation(t *testing.T) {
	m := NewManager(nil, &FillFirstSelector{}, nil)
	m.SetConfig(&config.Config{NoCooldownStatusCodes: []int{503}})
	fixture := &historyBootstrapExecutor{bootstrapDiagnosticsExecutor: &bootstrapDiagnosticsExecutor{
		authFallbackExecutor: &authFallbackExecutor{id: "claude"},
	}}
	m.RegisterExecutor(fixture)
	req := core.Request{Model: "synthetic-bootstrap-history"}
	for _, id := range []string{"a", "b"} {
		registerFallbackAuthForModel(t, m, &Auth{ID: id, Provider: "claude"}, req.Model)
	}
	ctx := m.WithRequestRetryBudgetForProviders(t.Context(), []string{"claude"}, 2)
	for i, id := range []string{"a", "b", "b", "a"} {
		opts := core.Options{Metadata: map[string]any{core.PinnedAuthMetadataKey: id}}
		if i == 1 || i == 2 {
			if !ConsumeRequestRetryBudget(ctx) {
				t.Fatal("bootstrap budget unexpectedly exhausted")
			}
			opts.ExecutionDiagnostics = fixture.diagnostics.ForBootstrapRetry()
			core.FinishUpstreamUsage(fixture.attempt, "", true, 503, 200, "server_error")
		}
		err := runCredentialRetryOperation(ctx, m, "stream", req, opts)
		if i < 2 {
			if statusCodeFromError(err) != 503 {
				t.Fatalf("round %d: unexpected failure %v", i, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		h := core.FinishUpstreamUsage(fixture.attempt, stableAuthIndex("id:"+id), false, 0, 0, "")
		if i == 3 {
			if h != nil {
				t.Fatal("unrelated stream inherited bootstrap history")
			}
			continue
		}
		if h.Len() != 3 || h.At(2).Outcome != "success" || h.At(2).StatusCode != 0 {
			t.Fatal("missing final stream result or invented HTTP status")
		}
		for j, previous := range []string{"a", "b"} {
			v := h.At(j)
			if v.ErrorCode != "http_503" || v.UpstreamStatusCode != 0 || v.AuthIndex != stableAuthIndex("id:"+previous) || v.DurationMS == nil {
				t.Fatalf("previous stream was absent or modified by a late callback: %+v", v)
			}
		}
	}
}

type historyTypedError struct{}

func (historyTypedError) Error() string                    { panic("dispatch history inspected response text") }
func (historyTypedError) Headers() http.Header             { panic("dispatch history inspected headers") }
func (historyTypedError) StatusCode() int                  { return http.StatusTooManyRequests }
func (historyTypedError) ExecutionResultErrorCode() string { return "rate_limit_exceeded" }

func TestExecutionDiagnosticsHistoryExplicitCommitWithoutReporter(t *testing.T) {
	d := &core.RequestExecutionDiagnostics{}
	slot := newAuthRequestSlot(d, nil)
	bind := func() context.Context {
		slot.BindCredential(&authRequestReservation{noOp: true}, "synthetic")
		return core.WithUpstreamAttemptSlot(core.WithRequestExecutionDiagnostics(t.Context(), d), slot)
	}
	ctx := bind()
	slot.Commit()
	auth := &Auth{ID: "private@example.invalid", Index: "0000000000000000"}
	if err := recordExecutionAttemptError(ctx, auth, "synthetic", historyTypedError{}); core.IsUpstreamAttemptError(err) {
		t.Fatal("diagnostics altered upstream error priority")
	}
	second := bind()
	core.MarkUpstreamAttempt(second)
	recordExecutionAttemptError(second, nil, "synthetic", context.DeadlineExceeded)
	h := core.FinishUpstreamUsage(second, "", true, 0, 0, "")
	if v := h.At(0); v.AuthIndex != auth.Index || v.ErrorCode != "rate_limit_exceeded" || v.StatusCode != 429 {
		t.Fatalf("typed error lost: %+v", v)
	}
	if v := h.At(1); v.StatusCode != 0 || v.ErrorCode != "request_deadline_exceeded" || v.AuthIndex != "" {
		t.Fatalf("wrong deadline evidence: %+v", v)
	}
}
