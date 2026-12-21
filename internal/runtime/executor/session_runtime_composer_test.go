package executor

import (
	"net/http"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestSessionRuntimeComposerScope(t *testing.T) {
	var first, second SessionRuntime
	defer first.Close()
	defer second.Close()
	resolve := func(runtime *SessionRuntime, caller string) string {
		t.Helper()
		e := runtime.XAI(&config.Config{}).httpExec
		opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Headers: http.Header{"X-Claude-Code-Session-Id": {"local"}}, Metadata: map[string]any{core.CallerScopeMetadataKey: caller}}
		req := core.Request{Model: "grok-composer-test", Payload: []byte(`{"input":"hello"}`)}
		p, err := e.prepareResponsesRequest(t.Context(), nil, req, opts, true)
		if err != nil || p == nil || p.sessionID == "" {
			t.Fatalf("prepare: %v", err)
		}
		return p.sessionID
	}
	a := resolve(&first, "first")
	b := resolve(&second, "first")
	if a == b {
		t.Error("two services resolved a shared conversation")
	}
	if a == resolve(&first, "second") {
		t.Error("two callers resolved a shared conversation")
	}
	if a != resolve(&first, "first") {
		t.Error("reload lost the active conversation")
	}
	first.Close()
	if a == resolve(&first, "first") {
		t.Error("retired service retained a conversation")
	}
	if b != resolve(&second, "first") {
		t.Error("closing a peer changed the survivor")
	}
}
