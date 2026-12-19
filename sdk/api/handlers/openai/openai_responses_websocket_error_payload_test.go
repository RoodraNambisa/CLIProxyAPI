package openai

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/tidwall/gjson"
)

type websocketSignatureBlock struct{}

func (websocketSignatureBlock) Error() string        { return "Forbidden" }
func (websocketSignatureBlock) StatusCode() int      { return http.StatusForbidden }
func (websocketSignatureBlock) ResponseBody() []byte { return []byte("error code: 1010") }

func TestResponsesWebsocketCloudflarePin(t *testing.T) {
	body := map[string]any{"error": map[string]any{"message": "display only"}}
	base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{ErrorResponseRewrites: []sdkconfig.ErrorResponseRewriteRule{
		{StatusCode: 403, ResponseStatusCode: 503, ResponseBody: &body},
	}}, nil)
	for _, tc := range []struct {
		name    string
		cause   error
		release bool
	}{
		{"plain", errors.New("Error Code: 1010"), false},
		{"handshake", websocketSignatureBlock{}, false},
		{"feedback", coreauth.NewProviderError(nil, websocketSignatureBlock{}), false},
		{"ordinary", errors.New("Forbidden"), true},
		{"similar", errors.New("error code: 10100"), true},
		{"quota", errors.New(`{"error":{"code":"insufficient_quota","message":"error code: 1010"}}`), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := &interfaces.ErrorMessage{StatusCode: http.StatusForbidden, Error: tc.cause}
			for _, failure := range []*interfaces.ErrorMessage{msg, base.RewriteExecutionErrorResponse(msg)} {
				released := shouldClearResponsesWebsocketPinnedAuth("a", "a", failure)
				if released != tc.release {
					t.Errorf("status %d: released=%t, want %t", failure.StatusCode, released, tc.release)
				}
				if !tc.release {
					next, _, fault := normalizeResponsesWebsocketRequestWithContext(
						[]byte(`{"type":"response.append","input":[{"role":"user","content":"retry"}]}`),
						[]byte(`{"model":"fixture","previous_response_id":"first","input":[]}`), nil, "last", !released)
					if fault != nil || gjson.GetBytes(next, "previous_response_id").Str != "last" {
						t.Error("incremental retry lost its last successful response")
					}
				}
			}
		})
	}
}

func TestResponsesWebsocketClientErrorProjection(t *testing.T) {
	const model = "ws-cooling-fixture"
	manager := coreauth.NewManager(nil, nil, nil)
	exec := &websocketCaptureExecutor{}
	manager.RegisterExecutor(exec)
	ctx := coreauth.WithSkipPersist(t.Context())
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(t.Name(), exec.Identifier(), []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { reg.UnregisterClient(t.Name()) })
	if _, err := manager.Register(ctx, &coreauth.Auth{ID: t.Name(), Provider: exec.Identifier()}); err != nil {
		t.Fatal(err)
	}
	delay := time.Minute
	manager.MarkResult(ctx, coreauth.Result{AuthID: t.Name(), Provider: exec.Identifier(), Model: model, RetryAfter: &delay, Error: &coreauth.Error{HTTPStatus: 429, Message: "private-upstream-body"}})
	_, failure := manager.ExecuteStream(ctx, []string{exec.Identifier()}, coreexecutor.Request{Model: model}, coreexecutor.Options{})
	selection := handlers.ExecutionErrorMessage(failure)
	if selection.StatusCode != 503 || !handlers.IsCooldownError(selection.Error) || selection.Addon.Get("Retry-After") == "" || exec.streamCalls != 0 {
		t.Fatalf("expected local cooldown before execution, got %v", failure)
	}
	base := handlers.NewBaseAPIHandlers(nil, manager)
	h := NewOpenAIResponsesAPIHandler(base)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
	cooldown := handlers.ExecutionErrorMessage(&coreauth.Error{HTTPStatus: 429, Code: "model_cooldown", Message: "cooling"})
	upstream := handlers.ExecutionErrorMessage(websocketPinnedFailoverStatusError{status: 429, msg: "ordinary rate limit"})
	signature := handlers.ExecutionErrorMessage(websocketSignatureBlock{})
	rewrite := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{ErrorResponseRewrites: []sdkconfig.ErrorResponseRewriteRule{{StatusCode: 429, ResponseStatusCode: 418}}}, nil)
	for _, tc := range []struct {
		name       string
		msg        *interfaces.ErrorMessage
		configured int
		status     int64
		code       string
	}{
		{"selection_default", selection, 0, 503, "internal_server_error"},
		{"cooldown_default", cooldown, 0, 429, "rate_limit_exceeded"},
		{"selection_explicit_429", selection, 429, 429, "rate_limit_exceeded"},
		{"selection", selection, 529, 529, "internal_server_error"},
		{"cooldown", cooldown, 529, 529, "internal_server_error"},
		{"upstream", upstream, 529, 429, "rate_limit_exceeded"},
		{"signature", signature, 529, 403, "unauthorized_client"},
		{"rewrite", rewrite.RewriteExecutionErrorResponse(cooldown), 529, 418, "rate_limit_exceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base.UpdateClients(&sdkconfig.SDKConfig{CooldownStatusCode: tc.configured})
			output := &recordedResponsesWebsocketOutput{}
			status, cause := tc.msg.StatusCode, tc.msg.Error
			frame, err := h.writePublicResponsesWebsocketError(c, output, nil, tc.msg)
			if err != nil || len(output.frames) != 1 || !bytes.Equal(output.frames[0], frame) {
				t.Fatalf("failed to write one error frame: %v", err)
			}
			if gjson.GetBytes(frame, "status").Int() != tc.status || gjson.GetBytes(frame, "error.code").Str != tc.code {
				t.Errorf("got status=%d code=%q, want %d %q", gjson.GetBytes(frame, "status").Int(), gjson.GetBytes(frame, "error.code").Str, tc.status, tc.code)
			}
			if gjson.GetBytes(frame, "headers.Retry-After").Str != tc.msg.Addon.Get("Retry-After") || bytes.Contains(frame, []byte("private-upstream-body")) {
				t.Error("lost retry hint or exposed a previous response")
			}
			if tc.msg.StatusCode != status || tc.msg.Error != cause {
				t.Error("wire projection changed the execution error")
			}
		})
	}
	output := &recordedResponsesWebsocketOutput{}
	newResponsesWebsocketWriter(output).closeForUpstreamDisconnect(websocketSignatureBlock{})
	if !output.closed || len(output.frames) != 1 || gjson.GetBytes(output.frames[0], "error.code").Str != "unauthorized_client" {
		t.Error("disconnect lost body-only 1010 classification")
	}
}

func TestResponsesWebsocketErrorPayloadPreservesStructuredCause(t *testing.T) {
	for _, payload := range []string{
		`{"type":"error","status":403,"error":{"type":"misalignment_policy_violation","message":"request rejected","param":"input","details":{"reason":"fixture"}}}`,
		`{"type":"response.failed","response":{"status_code":403,"error":{"type":"misalignment_policy_violation","message":"request rejected","param":"input"}}}`,
	} {
		buffer := []byte(payload)
		msg := responsesWebsocketErrorMessageFromPayload(buffer)
		if msg == nil || msg.StatusCode != 403 || !coreauth.IsRequestFaultError(msg.Error) {
			t.Fatal("structured request error lost during terminal parsing")
		}
		var status interface{ StatusCode() int }
		if !errors.As(msg.Error, &status) || status.StatusCode() != 403 {
			t.Fatal("error chain lost transport status")
		}
		for i := range buffer {
			buffer[i] = 'x'
		}
		if msg.Error.Error() != payload {
			t.Fatal("error retained a borrowed mutable buffer or lost fields")
		}
		base := handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{ErrorResponseRewrites: []sdkconfig.ErrorResponseRewriteRule{
			{StatusCode: 403, MessageContains: "response.failed", ResponseStatusCode: 418},
			{StatusCode: 403, MessageContains: "misalignment_policy_violation", ResponseStatusCode: 418},
			{StatusCode: 403, MessageContains: "request rejected", ResponseStatusCode: 422},
		}}, nil)
		projected := base.RewriteExecutionErrorResponse(msg)
		if projected.StatusCode != 422 || handlers.OriginalErrorStatusCode(projected) != 403 {
			t.Fatal("existing diagnostic-only response matching changed")
		}
		rewritten, err := rewriteResponsesWebsocketTerminalErrorPayload([]byte(payload), projected)
		if err != nil {
			t.Fatal(err)
		}
		path := "error"
		if gjson.Get(payload, "type").String() == "response.failed" {
			path = "response.error"
		}
		if gjson.GetBytes(rewritten, path+".type").String() != "misalignment_policy_violation" || gjson.GetBytes(rewritten, path+".param").String() != "input" {
			t.Fatal("status-only projection changed original error fields")
		}
		if msg.StatusCode != 403 || msg.Error.Error() != payload {
			t.Fatal("output projection mutated the classification error")
		}
	}
	if msg := responsesWebsocketErrorMessageFromPayload([]byte(`{"type":"response.completed"}`)); msg != nil {
		t.Fatal("successful terminal became an error")
	}
}
