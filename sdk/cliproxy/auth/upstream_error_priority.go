package auth

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type upstreamErrorHistoryKey struct{}
type upstreamErrorHistory struct {
	mu   sync.Mutex
	last error
}

func withUpstreamErrorHistory(ctx context.Context) (context.Context, *upstreamErrorHistory) {
	if ctx == nil {
		ctx = context.Background()
	}
	history := &upstreamErrorHistory{}
	return context.WithValue(ctx, upstreamErrorHistoryKey{}, history), history
}

func (h *upstreamErrorHistory) preferred(err error) error {
	if h == nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return executor.PreferUpstreamError(h.last, err)
}

func recordExecutionAttemptError(ctx context.Context, auth *Auth, provider string, err error, headers ...http.Header) error {
	err = executor.ErrorFromUpstreamAttempt(ctx, err)
	if err != nil && ctx != nil {
		finishFailedDispatch(ctx, auth, err)
	}
	if ctx != nil && executor.IsUpstreamAttemptError(err) {
		if history, ok := ctx.Value(upstreamErrorHistoryKey{}).(*upstreamErrorHistory); ok {
			recorded := err
			if len(headers) > 0 {
				recorded = newStreamBootstrapError(err, headers[0])
			}
			history.mu.Lock()
			history.last = withAuthErrorResponseSource(recorded, auth, provider)
			history.mu.Unlock()
		}
	}
	return err
}

// A provider may return an error before its reporter runs, or have no reporter
// at all. Only a counted transport binding can accept this fallback. Do not
// inspect the message, headers or response body to infer a classification.
func finishFailedDispatch(ctx context.Context, auth *Auth, err error) {
	var index, code string
	var status, upstream int
	if auth != nil {
		index = auth.Index
	}
	if e, ok := errors.AsType[executor.StatusError](err); ok {
		status = e.StatusCode()
	}
	if e, ok := errors.AsType[*Error](err); ok && e != nil {
		code = e.Code
		if e.Diagnostic != nil {
			upstream = e.Diagnostic.HTTPStatus
		}
	}
	if errors.Is(err, context.Canceled) {
		code = "request_canceled"
	} else if errors.Is(err, context.DeadlineExceeded) {
		code = "request_deadline_exceeded"
	} else if e, ok := errors.AsType[interface {
		error
		ExecutionResultErrorCode() string
	}](err); ok && code == "" {
		code = e.ExecutionResultErrorCode()
	}
	executor.FinishUpstreamUsage(ctx, index, true, status, upstream, code)
}
