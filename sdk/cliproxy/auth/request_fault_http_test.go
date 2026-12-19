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
