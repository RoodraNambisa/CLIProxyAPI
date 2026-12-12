package executor

import (
	"net/http"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCodexProtocolHeaderScope(t *testing.T) {
	original := http.Header{"X-Codex-Exclude": {"one", "two"}, "x-codex-exclude": {" three "}, "Authorization": {"do-not-copy"}, "Thread-Id": {"thread"}}
	h := http.Header{}
	fillCodexProtocolHeaders(h, original)
	original["X-Codex-Exclude"][0] = "other"
	if vs := h.Values("X-Codex-Exclude"); len(vs) != 3 || vs[0] != "one" || vs[2] != "three" || h.Get("Authorization") != "" {
		t.Fatal("unexpected selector or secret")
	}
	applyCodexRouteHint(h, &coreauth.Auth{Provider: "codex"}, []byte(`{"model":"actual","service_tier":"priority"}`))
	if v := h.Get("X-Codex-Routing-Hint"); v != "model=actual;tier=priority" {
		t.Fatal(v)
	}
	cfg := config.CodexIdentityPolicy{FingerprintMode: "off", TurnStatePolicy: config.CodexTurnStatePolicyGuardCrossAccount}
	digest := func(h http.Header) [32]byte {
		return helps.CodexIdentityConnectionDigest(helps.WithCodexIdentityConnection(t.Context(), cfg, h))
	}
	before := digest(h)
	h.Set("X-Client-Request-Id", "a-new-turn")
	if digest(h) != before {
		t.Fatal("per-request data fragmented a reusable connection")
	}
	h["X-Codex-Exclude"][1] = "changed"
	if digest(h) == before {
		t.Fatal("incompatible selectors reused the same connection")
	}
	h.Del("X-Codex-Routing-Hint")
	applyCodexRouteHint(h, &coreauth.Auth{Provider: "codex", Attributes: map[string]string{"api_key": "mock"}}, []byte(`{"model":"alias"}`))
	if h.Get("X-Codex-Routing-Hint") != "" {
		t.Fatal("subscription hint added on API-key route")
	}
}
