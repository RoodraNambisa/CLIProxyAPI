package auth

import (
	"errors"
	"net/http"
	"testing"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type cloudflareBodyError struct{}

func (*cloudflareBodyError) Error() string        { return "Forbidden" }
func (*cloudflareBodyError) StatusCode() int      { return http.StatusForbidden }
func (*cloudflareBodyError) ResponseBody() []byte { return []byte("error code: 1010") }

type wrappedHTTPResponse struct {
	response *Error
	body     string
}

func (e wrappedHTTPResponse) Error() string        { return e.response.Error() }
func (e wrappedHTTPResponse) Unwrap() error        { return e.response }
func (e wrappedHTTPResponse) ResponseBody() []byte { return []byte(e.body) }

func TestCloudflareClassificationUsesOutermostResponseBody(t *testing.T) {
	for _, tc := range []struct {
		body, message string
		want          bool
	}{
		{`{"error":{"message":"error code: 1010","code":"insufficient_quota"}}`, "error code: 1010", false},
		{"error code: 1010", "Forbidden", true},
	} {
		err := wrappedHTTPResponse{response: &Error{HTTPStatus: 403, Message: tc.message}, body: tc.body}
		if IsRequestFaultError(err) != tc.want {
			t.Errorf("body %q: want request fault=%t", tc.body, tc.want)
		}
		feedback := NewProviderError(nil, err)
		for _, result := range []*Error{feedback, cloneError(feedback), NewProviderError(nil, feedback)} {
			if IsRequestFaultError(result) != tc.want || isCredentialNeutralFailure(result) != tc.want {
				t.Errorf("body %q: classification changed after conversion to %+v", tc.body, result)
			}
		}
		if feedback.Message != tc.message || feedback.Diagnostic != nil {
			t.Fatal("feedback should retain only the provider's summary")
		}
	}
}

func TestCloudflareSummaryDoesNotSuppressQuotaCooldown(t *testing.T) {
	failure := wrappedHTTPResponse{
		response: &Error{HTTPStatus: http.StatusForbidden, Message: "error code: 1010"},
		body:     `{"error":{"code":"insufficient_quota","message":"error code: 1010"}}`,
	}
	for _, operation := range []string{"feedback", "execute", "count", "stream"} {
		t.Run(operation, func(t *testing.T) {
			manager, executor := newCredentialRetryLimitTestManagerWithAuthCount(t, 0, 1)
			executor.err = failure
			ctx := WithSkipPersist(t.Context())
			auth := manager.List()[0]
			req := core.Request{Model: "test-model"}
			if operation == "feedback" {
				manager.MarkResult(ctx, Result{
					AuthID: auth.ID, Provider: auth.Provider, Model: req.Model, Error: NewProviderError(auth, failure),
				})
			} else {
				err := runCredentialRetryOperation(ctx, manager, operation, req, core.Options{})
				if statusCodeFromError(err) != http.StatusForbidden || executor.Calls() != 1 {
					t.Fatalf("status %d, calls %d", statusCodeFromError(err), executor.Calls())
				}
			}
			current, _ := manager.GetByID(auth.ID)
			if state := current.ModelStates[req.Model]; state == nil || !state.Unavailable || state.NextRetryAfter.IsZero() {
				t.Fatal("a JSON quota rejection with a misleading summary must still cool the credential")
			}
		})
	}
}

type streamQuotaRejection struct {
	wrappedHTTPResponse
	t *testing.T
}

func (e streamQuotaRejection) AuthErrorDiagnostic() *ErrorDiagnostic {
	e.t.Error("stream feedback requested private diagnostics")
	return &ErrorDiagnostic{ResponseBody: "private diagnostic", Retryable: true}
}

func TestStreamQuotaSummaryCooldown(t *testing.T) {
	const model = "test-model"
	rejection := wrappedHTTPResponse{
		response: &Error{HTTPStatus: 403, Message: "error code: 1010"},
		body:     `{"error":{"code":"insufficient_quota","message":"error code: 1010"}}`,
	}
	for _, stage := range []string{"direct", "single", "fallback", "bootstrap", "after-output"} {
		t.Run(stage, func(t *testing.T) {
			failure := streamQuotaRejection{rejection, t}
			m, _ := newCredentialRetryLimitTestManagerWithAuthCount(t, 0, 1)
			auth := m.List()[0]
			ctx := WithSkipPersist(t.Context())
			models := []string{model}
			exec := &streamResultTestExecutor{
				id:      auth.Provider,
				results: map[string]*core.StreamResult{model: streamErrorResult(nil, failure)},
			}
			switch stage {
			case "direct":
				exec.results = nil
				exec.errors = map[string]error{model: failure}
			case "single":
				ctx = core.WithSingleAttempt(ctx)
			case "fallback":
				models = append(models, "second")
				exec.results["second"] = successfulStreamResult("ok")
			case "after-output":
				ch := make(chan core.StreamChunk, 2)
				ch <- core.StreamChunk{Payload: []byte("partial")}
				ch <- core.StreamChunk{Err: failure}
				close(ch)
				exec.results[model] = &core.StreamResult{Chunks: ch}
			}
			stream, err := m.executeStreamWithModelPool(ctx, ctx, exec, auth, []string{auth.Provider}, auth.Provider,
				core.Request{Model: model}, core.Options{}, model, models, len(models) > 1, OAuthModelAliasResult{}, nil)
			if stream != nil {
				for chunk := range stream.Chunks {
					if chunk.Err != nil {
						err = chunk.Err
					}
				}
			}
			calls, _ := exec.snapshot()
			if len(calls) != len(models) || (stage == "fallback" && err != nil) || (stage != "fallback" && !errors.Is(err, failure)) {
				t.Fatalf("unexpected retry or cause: calls=%v err=%v", calls, err)
			}
			current, _ := m.GetByID(auth.ID)
			state := current.ModelStates[model]
			if state == nil || !state.Unavailable || state.NextRetryAfter.IsZero() {
				t.Fatal("stream feedback lost the quota cooldown")
			}
			if got := state.LastError; got == nil || got.HTTPStatus != 403 || got.IsCloudflareSignatureBlock() ||
				got.Diagnostic != nil || got.Retryable || got.Message != failure.Error() {
				t.Fatal("stream feedback changed classification or retained private diagnostics")
			}
		})
	}
}

func TestRequestFaultStopsCredentialFallback(t *testing.T) {
	for name, failure := range map[string]error{
		"method":       &Error{HTTPStatus: 405, Message: "Method Not Allowed"},
		"method_model": &Error{HTTPStatus: 405, Message: modelNotFoundFixture},
		"signature":    &Error{HTTPStatus: 403, Code: "request_scoped", Message: "error code: 1010"},
		"body":         &cloudflareBodyError{},
	} {
		for _, operation := range []string{"execute", "count", "stream"} {
			t.Run(name+"/"+operation, func(t *testing.T) {
				manager, executor := newCredentialRetryLimitTestManagerWithAuthCount(t, 0, 3)
				manager.SetRetryConfig(3, 0, 0)
				executor.err = failure
				req := core.Request{Model: "test-model"}
				var err error
				switch operation {
				case "execute":
					_, err = manager.Execute(t.Context(), []string{"claude"}, req, core.Options{})
				case "count":
					_, err = manager.ExecuteCount(t.Context(), []string{"claude"}, req, core.Options{})
				case "stream":
					_, err = manager.ExecuteStream(t.Context(), []string{"claude"}, req, core.Options{})
				}
				if !errors.Is(err, failure) || statusCodeFromError(err) != statusCodeFromError(failure) || executor.Calls() != 1 {
					t.Fatalf("error = %v, calls = %d", err, executor.Calls())
				}
				if manager.SnapshotRequestErrorRetryPolicy()(err) || IsPolicyRefusalError(err) {
					t.Fatal("unexpected retry or policy refusal")
				}
				for _, auth := range manager.List() {
					if auth.Unavailable || !auth.NextRetryAfter.IsZero() || auth.Quota.Exceeded || len(auth.ModelStates) > 0 {
						t.Fatal("request failure changed credential availability")
					}
				}
			})
		}
	}
}

func TestRequestFaultHTTPFeedback(t *testing.T) {
	for _, tc := range []struct {
		err  *Error
		want bool
	}{
		{&Error{HTTPStatus: 405}, true},
		{&Error{HTTPStatus: 405, Code: "model_not_found"}, true},
		{&Error{HTTPStatus: 405, Message: "Unknown model: fixture"}, true},
		{&Error{HTTPStatus: 403, Message: "Error Code: 1010"}, true},
		{NewProviderError(nil, &cloudflareBodyError{}), true},
		{&Error{HTTPStatus: 403, Message: "error code: 10100"}, false},
		{&Error{HTTPStatus: 403, Message: `{"error":{"message":"error code: 1010","code":"insufficient_quota"}}`}, false},
		{&Error{HTTPStatus: 429, Message: "error code: 1010"}, false},
	} {
		if IsRequestFaultError(tc.err) != tc.want || isCredentialNeutralFailure(cloneError(tc.err)) != tc.want {
			t.Errorf("unexpected classification for %+v", tc.err)
		}
	}
}
