package executor

import (
	"context"
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func replayCaller(name string) context.Context {
	g := &gin.Context{}
	g.Set("apiKey", name)
	return context.WithValue(context.Background(), "gin", g)
}

func TestAntigravityReplayCallerSurvivesCredentialSwitch(t *testing.T) {
	var first, peer SessionRuntime
	defer first.Close()
	defer peer.Close()
	start := []byte(`{"sessionId":"same","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}}`)
	follow := []byte(`{"sessionId":"same","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]},{"role":"user","parts":[{"functionResponse":{"id":"id1","name":"Read","response":{"result":"ok"}}}]}]}}`)
	result := []byte(`{"response":{"candidates":[{"content":{"parts":[{"thoughtSignature":"fixture-first","functionCall":{"name":"Read","args":{},"id":"id1"}}]}}]}}`)
	prepare := func(r *SessionRuntime, caller, account string, body []byte) antigravityAttempt {
		e := r.Antigravity(&config.Config{})
		defer e.Close()
		req := &antigravityRequest{model: "gemini-3-flash-agent", auth: &cliproxyauth.Auth{ID: account}, translated: cliproxyexecutor.NewReleasableBytes(body)}
		a, err := e.prepareAntigravityAttempt(replayCaller(caller), req, false)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	source := prepare(&first, "clientA", "account1", start)
	// Completion callbacks may run without the original HTTP context.
	helps.CacheAntigravityReasoningReplayFromResponse(context.Background(), source.replay, start, result)
	check := func(r *SessionRuntime, caller string, want bool) {
		t.Helper()
		a := prepare(r, caller, "account2", follow)
		if got := gjson.GetBytes(a.payload, "request.contents.1.parts.0.functionCall").Exists(); got != want {
			t.Fatalf("replayed=%t want=%t", got, want)
		}
	}
	check(&peer, "clientA", false)
	check(&first, "clientB", false)
	check(&first, "clientA", true)
	if err := helps.ClearAntigravityReasoningReplayOnInvalidSignature(context.Background(), source.replay, http.StatusBadRequest, []byte("invalid thoughtSignature")); err != nil {
		t.Fatal(err)
	}
	check(&first, "clientA", false)
	first.Close()
	helps.CacheAntigravityReasoningReplayFromResponse(context.Background(), source.replay, start, result)
	check(&first, "clientA", false)
}

func TestXAIReplayBoundToServiceAndCaller(t *testing.T) {
	var first, peer SessionRuntime
	defer first.Close()
	defer peer.Close()
	auth := &cliproxyauth.Auth{ID: "test-owner"}
	req := cliproxyexecutor.Request{Model: "grok-4.3", Payload: []byte(`{"model":"grok-4.3","messages":[{"role":"user","content":"hi"}]}`)}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatClaude, Metadata: map[string]any{cliproxyexecutor.ExecutionSessionMetadataKey: "same"}}
	prepare := func(e *XAIExecutor, caller string) *xaiPreparedRequest {
		ready, err := e.prepareResponsesRequest(replayCaller(caller), auth, req, opts, false)
		if err != nil {
			t.Fatal(err)
		}
		if !ready.replayScope.valid() {
			t.Fatal("missing scope")
		}
		return ready
	}
	original := prepare(first.XAI(&config.Config{}).httpExec, "clientA")
	completed := []byte(`{"response":{"output":[{"type":"reasoning","encrypted_content":"` + makeValidXAIEncryptedContent(9) + `"}]}}`)
	cacheXAIReasoningReplayFromCompleted(context.Background(), original.replayScope, completed)
	check := func(r *SessionRuntime, caller string, want bool) {
		t.Helper()
		got := prepare(r.XAI(&config.Config{}).wsExec.XAIExecutor, caller)
		if found := gjson.GetBytes(got.body, "input.0.encrypted_content").Exists(); found != want {
			t.Fatalf("replayed=%t want=%t", found, want)
		}
	}
	check(&peer, "clientA", false)
	check(&first, "clientB", false)
	check(&first, "clientA", true)
	first.Close()
	cacheXAIReasoningReplayFromCompleted(context.Background(), original.replayScope, completed)
	check(&first, "clientA", false)
}
