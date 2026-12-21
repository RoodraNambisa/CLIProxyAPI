package management

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"golang.org/x/crypto/bcrypt"
)

func managementProofConfig(t testing.TB, secret string) *config.Config {
	t.Helper()
	hash, err := bcrypt.GenerateFromPassword([]byte(secret), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	return &config.Config{RemoteManagement: config.RemoteManagement{AllowRemote: true, SecretKey: string(hash)}}
}

func TestManagementProofScopeAndExpiration(t *testing.T) {
	const key = "unit-fixture"
	first := managementProofConfig(t, key)
	h := &Handler{settings: configurationStore{draft: first}}
	cfg := h.currentConfig()
	if h.access.matchesManagementKey(h.accessPolicy(cfg), "different") || h.access.proof.Load() != nil {
		t.Fatal("failed verification was retained")
	}
	before := time.Now()
	if !h.access.matchesManagementKey(h.accessPolicy(cfg), key) {
		t.Fatal("initial comparison")
	}
	proof := h.access.proof.Load()
	if proof == nil || proof.expires.Before(before.Add(managementProofLifetime)) || proof.expires.After(time.Now().Add(managementProofLifetime)) {
		t.Fatal("missing or unbounded lifetime")
	}
	if h.access.matchesManagementKey(h.accessPolicy(cfg), " "+key) || h.access.matchesManagementKey(h.accessPolicy(cfg), "") || !h.access.matchesManagementKey(h.accessPolicy(cfg), key) || h.access.proof.Load() != proof {
		t.Fatal("a miss or hit replaced the proof")
	}
	expired := *proof
	expired.expires = time.Now().Add(-time.Second)
	h.access.proof.Store(&expired)
	if !h.access.matchesManagementKey(h.accessPolicy(cfg), key) || h.access.proof.Load() == &expired {
		t.Fatal("expired comparison was reused")
	}
	current := h.access.proof.Load()
	// A new salted hash for the same password requires its own check.
	if err := h.SetConfig(managementProofConfig(t, key)); err != nil {
		t.Fatal(err)
	}
	if !h.access.matchesManagementKey(h.accessPolicy(h.currentConfig()), key) || h.access.proof.Load() == current {
		t.Fatal("changed hash reused its predecessor")
	}
	if err := h.SetConfig(managementProofConfig(t, "replacement")); err != nil {
		t.Fatal(err)
	}
	next := h.currentConfig()
	if h.access.matchesManagementKey(h.accessPolicy(next), key) || !h.access.matchesManagementKey(h.accessPolicy(next), "replacement") {
		t.Fatal("rotation not applied")
	}
	fresh := h.access.proof.Load()
	if !h.access.matchesManagementKey(h.accessPolicy(cfg), key) || h.access.proof.Load() != fresh {
		t.Fatal("an older request displaced current proof")
	}
	if h.access.matchesManagementKey(h.accessPolicy(&config.Config{}), "replacement") {
		t.Fatal("missing configuration allowed a cached success")
	}
	other := &Handler{settings: configurationStore{draft: next}}
	if other.access.proof.Load() != nil || !other.access.matchesManagementKey(other.accessPolicy(other.currentConfig()), "replacement") || other.access.proof.Load() == fresh {
		t.Fatal("handler proof not isolated")
	}
}

func TestManagementProofRetainsAccessChecks(t *testing.T) {
	const remote = "192.0.2.1"
	const key = "fixture-access"
	cfg := managementProofConfig(t, key)
	h := &Handler{settings: configurationStore{draft: cfg, path: filepath.Join(t.TempDir(), "config.yaml")}, access: managementAccess{failed: map[string]*attemptInfo{}, localPassword: "fixture-local", envSecret: "fixture-env"}}
	router := gin.New()
	calls := 0
	router.PATCH("/debug", h.Middleware(), func(c *gin.Context) { calls++; c.Status(http.StatusNoContent) })
	send := func(host, header, value, expected string, status int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPatch, "/debug", nil)
		req.RemoteAddr = host + ":9123"
		req.Header.Set(header, value)
		if expected != "" {
			req.Header.Set(ExpectedServerIDHeader, expected)
		}
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		if out.Code != status {
			t.Fatalf("received %d, expected %d", out.Code, status)
		}
	}
	send("127.0.0.1", "Authorization", "Bearer fixture-local", "", 204)
	send(remote, "X-Management-Key", "fixture-env", "", 204)
	if h.access.proof.Load() != nil {
		t.Fatal("local and environment comparisons must remain independent")
	}
	send(remote, "Authorization", "Bearer "+key, "", 204)
	proof := h.access.proof.Load()
	if proof == nil {
		t.Fatal("no proof")
	}
	send(remote, "X-Management-Key", key, "another-instance", 409)
	send(remote, "Authorization", "fixture-local", "", 401)
	send(remote, "X-Management-Key", key, "", 204)
	if a := h.access.failed[remote]; a == nil || a.count != 0 {
		t.Fatal("successful verification failed to clear the counter")
	}
	for range 5 {
		send(remote, "Authorization", "", "", 401)
	}
	send(remote, "Authorization", "Bearer "+key, "", 403)
	cfg.RemoteManagement.AllowRemote = false
	if err := h.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	send("192.0.2.2", "Authorization", key, "", 403)
	send("127.0.0.1", "Authorization", key, "", 204)
	if calls != 5 || h.access.proof.Load() != proof {
		t.Fatalf("unexpected mutation count %d or proof change", calls)
	}
}

func BenchmarkManagementVerifiedRequest(b *testing.B) {
	h := &Handler{settings: configurationStore{draft: managementProofConfig(b, "benchmark")}}
	cfg := h.currentConfig()
	if !h.access.matchesManagementKey(h.accessPolicy(cfg), "benchmark") {
		b.Fatal("initial comparison failed")
	}
	b.ReportAllocs()
	for b.Loop() {
		if !h.access.matchesManagementKey(h.accessPolicy(cfg), "benchmark") {
			b.Fatal("comparison failed")
		}
	}
}

func TestManagementBlockedResponseReportsRemainingTime(t *testing.T) {
	const peer = "192.0.2.50"
	expiry := time.Now().Add(153 * time.Second)
	state := &attemptInfo{blockedUntil: expiry}
	h := &Handler{access: managementAccess{failed: map[string]*attemptInfo{peer: state}}}
	router := gin.New()
	router.GET("/fixture", h.Middleware(), func(c *gin.Context) { t.Fatal("blocked request reached the handler") })
	req := httptest.NewRequest(http.MethodGet, "/fixture", nil)
	req.RemoteAddr = peer + ":1000"
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	var body struct {
		Error      string `json:"error"`
		Code       string `json:"code"`
		RetryAfter int    `json:"retry_after"`
	}
	if w.Code != 403 || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Code != "management_ip_banned" || body.RetryAfter < 1 || body.RetryAfter > 153 || w.Header().Get("Retry-After") != strconv.Itoa(body.RetryAfter) || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("missing retry information: %d %s", w.Code, w.Body.String())
	}
	if !strings.HasSuffix(body.Error, "Try again in "+(time.Duration(body.RetryAfter)*time.Second).String()) || strings.Contains(w.Body.String(), peer) || !state.blockedUntil.Equal(expiry) || state.count != 0 {
		t.Fatal("a blocked read must not change the restriction or disclose the address")
	}
}
