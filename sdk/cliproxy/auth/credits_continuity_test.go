package auth

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"testing"
)

func TestQuotaFallbackRequiresContinuousPermission(t *testing.T) {
	m := NewManagerWithIsolatedModels(nil, nil, nil)
	allow := &config.Config{}
	allow.QuotaExceeded.AntigravityCredits = true
	m.SetConfig(&config.Config{})
	before := m.WithRoutingPolicySnapshot(t.Context())
	opts := core.Options{}
	first := m.requestRounds(before, []string{"antigravity"}, core.Request{}, opts, core.RequestOperationExecute)
	first.lastErr = &Error{HTTPStatus: 429}
	m.SetConfig(allow)
	if AntigravityCreditsAllowed(before) {
		t.Fatal("earlier executor opted in")
	}
	if first.allowCreditsFallback(before, opts) {
		t.Error("later enablement changed the earlier request")
	}
	enabled := m.WithRoutingPolicySnapshot(t.Context())
	second := m.requestRounds(enabled, []string{"antigravity"}, core.Request{}, opts, core.RequestOperationStream)
	second.lastErr = &Error{HTTPStatus: 503}
	m.SetConfig(allow)
	if !second.allowCreditsFallback(enabled, opts) {
		t.Fatal("unrelated update revoked an enabled request")
	}
	m.SetConfig(&config.Config{})
	if second.allowCreditsFallback(enabled, opts) {
		t.Error("disable did not revoke a pending fallback")
	}
	m.SetConfig(allow)
	if AntigravityCreditsAllowed(enabled) || !AntigravityCreditsAllowed(m.WithRoutingPolicySnapshot(t.Context())) {
		t.Fatal("old and new executor permissions not distinguished")
	}
	if second.allowCreditsFallback(enabled, opts) {
		t.Error("reenablement revived an obsolete request")
	}
}
