package auth

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageOriginalTier(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	opts := core.Options{OriginalRequest: []byte(`{"service_tier":"priority"}`)}
	ctx := manager.withUsageMetadata(t.Context(), core.Request{Payload: []byte(`{"service_tier":"flex"}`)}, opts)
	if usage.ClientServiceTier(ctx) != "priority" {
		t.Fatal("provider payload changed the original selection")
	}
	if usage.ClientServiceTier(manager.withUsageMetadata(t.Context(), core.Request{}, core.Options{})) != "" {
		t.Fatal("invented a missing tier")
	}
}

func TestUsageIdentityPolicy(t *testing.T) {
	headers := http.Header{"Session-Id": {"original"}, "X-Client-Request-Id": {"client-request"}}
	read := func(mode, scope, payload string) usage.CorrelationIDs {
		manager := NewManager(nil, nil, nil)
		manager.SetConfig(&config.Config{UsageStatisticsEnabled: true, UsageCorrelationIDMode: mode})
		ctx := context.WithValue(t.Context(), "gin", &gin.Context{Request: &http.Request{Header: headers}})
		ctx = manager.withUsageIdentity(ctx, core.Request{Payload: []byte(`{"session_id":"converged"}`)}, core.Options{OriginalRequest: []byte(payload), Metadata: map[string]any{core.CallerScopeMetadataKey: scope}})
		return usage.CorrelationFromContext(ctx)
	}
	const frame = `{"client_metadata":{"thread_id":"child","x-codex-parent-thread-id":"original","x-client-request-id":"turn-request"}}`
	root := read("", "a", "{}")
	child := read("masked", "a", frame)
	if !strings.HasPrefix(root.SessionID, "sha256:") || root.SessionID != child.ParentSessionID || root.SessionID == child.SessionID || child.ClientRequestID == "" || child.ClientRequestID == "turn-request" {
		t.Fatalf("invalid masked hierarchy: %+v %+v", root, child)
	}
	if read("masked", "a", frame) != child || read("masked", "b", frame).SessionID == child.SessionID {
		t.Fatal("unstable or unscoped masking")
	}
	if read("raw", "a", frame) != (usage.CorrelationIDs{SessionID: "child", ParentSessionID: "original", ClientRequestID: "turn-request"}) {
		t.Fatal("wrong raw frame identity")
	}
	if read("raw", "a", "{}") != (usage.CorrelationIDs{SessionID: "original", ClientRequestID: "client-request"}) {
		t.Fatal("lost original client request")
	}
	if read("off", "a", frame) != (usage.CorrelationIDs{}) {
		t.Fatal("disabled collection retained an identity")
	}
}

func BenchmarkUsageIdentityDisabled(b *testing.B) {
	manager := NewManager(nil, nil, nil)
	manager.SetConfig(&config.Config{UsageStatisticsEnabled: true, UsageCorrelationIDMode: "off"})
	req := core.Request{Payload: make([]byte, 1<<20)}
	b.ReportAllocs()
	for b.Loop() {
		manager.withUsageIdentity(b.Context(), req, core.Options{})
	}
}

func TestUsageIdentityDoesNotLeakFromReusedContext(t *testing.T) {
	manager := NewManager(nil, nil, nil)
	previous := usage.CorrelationIDs{SessionID: "child", ParentSessionID: "root", ClientRequestID: "client"}
	ctx := usage.WithCorrelation(t.Context(), previous)
	for _, mode := range []string{"off", "masked", "raw"} {
		manager.SetConfig(&config.Config{UsageStatisticsEnabled: true, UsageCorrelationIDMode: mode})
		req := core.Request{}
		if mode == "off" {
			req.Payload = []byte(`{"session_id":"ignored"}`)
		}
		current := manager.withUsageIdentity(ctx, req, core.Options{})
		if usage.CorrelationFromContext(current) != (usage.CorrelationIDs{}) || usage.CorrelationFromContext(ctx) != previous {
			t.Fatalf("invalid correlation isolation for %s", mode)
		}
	}
}
