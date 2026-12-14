package executor

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

type retryUsageExecutor struct {
	mixedProviderUsageExecutor
	first string
	local error
	late  func()
	calls int
}

func (e *retryUsageExecutor) Execute(ctx context.Context, a *auth.Auth, req core.Request, opts core.Options) (core.Response, error) {
	e.calls++
	r := helps.NewExecutorUsageReporter(ctx, e, req.Model, a)
	if a.ID == e.first {
		core.MarkUpstreamAttempt(ctx)
		r.ObserveHTTPResponse(503, http.Header{"X-Request-Id": {"first-wire"}})
		if opts.Stream {
			opts.ExecutionDiagnostics.SetFailure("upstream", "service_unavailable")
			e.late = func() { r.PublishFailure(ctx, e.err) }
		} else {
			r.PublishFailure(ctx, e.err)
		}
		return core.Response{}, e.err
	}
	if opts.Stream {
		opts.ExecutionDiagnostics.SetFailure("selection", "local_rejection")
	}
	r.PublishFailure(ctx, e.local)
	return core.Response{}, e.local
}

func (e *retryUsageExecutor) CountTokens(ctx context.Context, a *auth.Auth, req core.Request, opts core.Options) (core.Response, error) {
	return e.Execute(ctx, a, req, opts)
}

func (e *retryUsageExecutor) ExecuteStream(ctx context.Context, a *auth.Auth, req core.Request, opts core.Options) (*core.StreamResult, error) {
	_, err := e.Execute(ctx, a, req, opts)
	return nil, err
}

func TestRetryUsageFollowsReturnedFailure(t *testing.T) {
	for _, mode := range []string{"execute", "count", "stream", "local", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			first, last := t.Name()+"-a", t.Name()+"-b"
			records := make(chan usage.Record, 4)
			usage.RegisterPlugin(&mixedProviderUsagePlugin{
				authIDs: map[string]struct{}{first: {}, last: {}}, records: records, done: t.Context().Done(),
			})
			e := &retryUsageExecutor{
				mixedProviderUsageExecutor: mixedProviderUsageExecutor{id: "synthetic-retry", err: &auth.Error{HTTPStatus: 503, Code: "service_unavailable"}},
				first:                      first, local: errors.New("local rejection"),
			}
			m := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
			m.SetRetryConfig(0, 0, 0)
			m.RegisterExecutor(e)
			req := core.Request{Model: "synthetic-retry"}
			wantCalls := 1
			if mode != "local" {
				wantCalls++
				registerMixedProviderUsageAuth(t, m, e.id, first, req.Model, "10")
			}
			registerMixedProviderUsageAuth(t, m, e.id, last, req.Model, "0")
			if mode == "deadline" {
				e.local = context.DeadlineExceeded
			}
			var err error
			switch mode {
			case "stream":
				_, err = m.ExecuteStream(t.Context(), []string{e.id}, req, core.Options{Stream: true})
			case "count":
				_, err = m.ExecuteCount(t.Context(), []string{e.id}, req, core.Options{})
			default:
				_, err = m.Execute(t.Context(), []string{e.id}, req, core.Options{})
			}
			if e.late != nil {
				e.late()
			}
			if errBarrier := usage.DefaultManager().Barrier(t.Context()); errBarrier != nil || len(records) != 1 || e.calls != wantCalls {
				t.Fatalf("calls=%d records=%d barrier=%v", e.calls, len(records), errBarrier)
			}
			got := <-records
			if !got.Failed || !got.UpstreamCommitted || got.Execution.CredentialSwitches != 0 || got.AttemptDetails != nil {
				t.Fatalf("unexpected accounting: %+v", got)
			}
			if mode == "local" || mode == "deadline" {
				var attempts uint16
				if mode == "deadline" {
					attempts = 1
				}
				if !errors.Is(err, e.local) || got.AuthID != last || got.FailureStage != "execution" ||
					got.Execution.Attempts != attempts || got.UpstreamStatusCode != 0 || got.UpstreamRequestID != "" {
					t.Fatalf("local failure borrowed upstream evidence: %v %+v", err, got)
				}
			} else if !errors.Is(err, e.err) || got.AuthID != first || got.FailureStage != "upstream" || got.StatusCode != 503 ||
				got.ErrorCode != "service_unavailable" || got.Execution.Attempts != 1 || got.UpstreamStatusCode != 503 || got.UpstreamRequestID != "first-wire" {
				t.Fatalf("lost upstream failure: %v %+v", err, got)
			}
		})
	}
}
