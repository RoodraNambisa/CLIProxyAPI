package management

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func pollLoginStatus(t *testing.T, h *Handler, state string, strict bool) (string, string) {
	t.Helper()
	target := "/get-auth-status?state=" + state
	if strict {
		target += "&require_known=true"
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", target, nil)
	h.GetAuthStatus(c)
	var result struct{ Status, Code string }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("status response is not a non-cacheable result")
	}
	return result.Status, result.Code
}

func TestVerifiedLoginStatus(t *testing.T) {
	const id = "known-session"
	h := &Handler{}
	check := func(owner *Handler, want string) {
		t.Helper()
		status, code := pollLoginStatus(t, owner, id, true)
		if status != want || want == "error" && code != "oauth_result_unavailable" {
			t.Errorf("got %q %q, want %q", status, code, want)
		}
	}
	check(h, "error")
	if status, _ := pollLoginStatus(t, h, id, false); status != "ok" {
		t.Fatal("legacy response changed")
	}
	h.oauth.Register(id, "codex")
	check(h, "wait")
	if !h.oauth.BeginSave(id, "codex") {
		t.Fatal("save rejected")
	}
	check(h, "wait")
	h.oauth.Complete(id)
	check(h, "ok")
	check(&Handler{}, "error")
	h.oauth.Register(id, "anthropic")
	check(h, "wait")
	h.oauth.Complete(id)
	check(h, "error")
}

func TestVerifiedLoginExpirations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &Handler{}
		h.oauth.ttl = time.Minute
		h.oauth.Register("pending", "codex")
		h.oauth.Register("saved", "xai")
		if !h.oauth.BeginSave("saved", "xai") {
			t.Fatal("save rejected")
		}
		h.oauth.Complete("saved")
		time.Sleep(45 * time.Second)
		if status, _ := pollLoginStatus(t, h, "saved", true); status != "ok" {
			t.Fatal("success lost early")
		}
		time.Sleep(20 * time.Second)
		if _, code := pollLoginStatus(t, h, "saved", true); code != "oauth_result_unavailable" {
			t.Fatal("read extended saved evidence")
		}
		if status, _ := pollLoginStatus(t, h, "pending", true); status != "error" {
			t.Fatal("expired pending session succeeded")
		}
	})
}

func TestVerifiedLoginEvidenceBound(t *testing.T) {
	h := &Handler{}
	for i := 0; i <= maxLoginReceipts; i++ {
		id := fmt.Sprintf("attempt-%d", i)
		h.oauth.Register(id, "copilot")
		if !h.oauth.BeginSave(id, "copilot") {
			t.Fatal("save rejected")
		}
		h.oauth.Complete(id)
	}
	if _, code := pollLoginStatus(t, h, "attempt-0", true); code != "oauth_result_unavailable" {
		t.Fatal("oldest result was not released")
	}
	if status, _ := pollLoginStatus(t, h, fmt.Sprintf("attempt-%d", maxLoginReceipts), true); status != "ok" {
		t.Fatal("latest result missing")
	}
}

func TestVerifiedLoginRetiresWithItsCredentialTarget(t *testing.T) {
	h := &Handler{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if !h.oauth.registerPending(t.Context(), "retired", "meta", nil, ctx) || !h.oauth.BeginSave("retired", "meta") {
		t.Fatal("save rejected")
	}
	h.oauth.Complete("retired")
	cancel()
	if _, code := pollLoginStatus(t, h, "retired", true); code != "oauth_result_unavailable" {
		t.Fatal("old installation confirmed")
	}
}

func TestVerifiedLoginCapability(t *testing.T) {
	for _, isolated := range []bool{false, true} {
		h := NewHandlerWithoutConfigFilePath(&config.Config{}, nil)
		h.sentinelOnly = isolated
		t.Cleanup(func() { _ = h.Shutdown(context.Background()) })
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/config", nil)
		h.GetConfig(c)
		var response map[string]any
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &response) != nil || response["oauth-result-tracking-supported"] != !isolated {
			t.Fatalf("capability mismatch for isolated=%v", isolated)
		}
	}
}
