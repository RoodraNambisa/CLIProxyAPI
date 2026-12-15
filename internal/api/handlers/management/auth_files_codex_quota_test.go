package management

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type codexQuotaViewExecutor struct {
	codexPlanRefreshTestExecutor
	observe func(http.Header)
}

func (e *codexQuotaViewExecutor) Execute(ctx context.Context, auth *coreauth.Auth, _ core.Request, _ core.Options) (core.Response, error) {
	observer := core.CodexQuotaObserverFromContext(ctx)
	if observer != nil {
		e.observe = func(headers http.Header) { observer(auth.ID, auth.RuntimeInstanceID(), "http", headers) }
	}
	return core.Response{Payload: []byte(`{"output":[]}`)}, nil
}

func TestCodexQuotaManagementListsReadLatestRuntimeObservation(t *testing.T) {
	h, manager, authDir := newAuthFilesPaginationTestHandler(t, true)
	cfg := &config.Config{AuthDir: authDir, Codex: config.CodexConfig{ObserveQuota: true}, RemoteManagement: config.RemoteManagement{AuthFilesPagination: config.AuthFilesPaginationConfig{Enabled: true}}}
	if err := h.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	manager.SetConfig(cfg)
	registerAuthFilesPaginationTestAuth(t, manager, authDir, "quota.json", "codex", false, "", 0, false, "plus")
	path := filepath.Join(authDir, "quota.json")
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient("quota.json", "codex", []*registry.ModelInfo{{ID: "quota-fixture"}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient("quota.json") })
	executor := &codexQuotaViewExecutor{}
	manager.RegisterExecutor(executor)
	if _, err := manager.Execute(t.Context(), []string{"codex"}, core.Request{Model: "quota-fixture"}, core.Options{}); err != nil {
		t.Fatal(err)
	}
	if executor.observe == nil {
		t.Fatal("request did not install an observation sink")
	}
	router := gin.New()
	router.GET("/auth-files", h.ListAuthFiles)
	check := func(enabled bool, percent string) string {
		var version string
		t.Helper()
		for _, endpoint := range []string{"/auth-files", "/auth-files?paged=true&page_size=10"} {
			recorder := performAuthFilesPaginationRequest(router, endpoint)
			if recorder.Code != http.StatusOK || recorder.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("quota list lost status or no-store contract")
			}
			var body struct {
				Files []struct {
					Version     string                          `json:"quota_observation_version"`
					Enabled     bool                            `json:"quota_observation_enabled"`
					Observation *coreauth.CodexQuotaObservation `json:"quota_observation"`
				} `json:"files"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil || len(body.Files) != 1 {
				t.Fatalf("invalid auth list: %v", err)
			}
			file := body.Files[0]
			if file.Version == "" || (version != "" && version != file.Version) {
				t.Fatal("paged and full lists disagree on quota version")
			}
			version = file.Version
			if file.Enabled != enabled || (file.Observation == nil) != (percent == "") {
				t.Fatal("wrong enabled state or historical observation visibility")
			}
			if percent != "" && (len(file.Observation.Signals) != 1 || file.Observation.Signals["X-Codex-Primary-Used-Percent"] != percent || file.Observation.Source != "http" || file.Observation.ObservedAt.IsZero()) {
				t.Fatal("list reused cached quota or exposed unfiltered response headers")
			}
			if percent != "" && (len(file.Observation.Pools) != 1 || file.Observation.Pools[0].ID != "codex" || file.Observation.Pools[0].Signals["X-Codex-Primary-Used-Percent"] != percent) {
				t.Fatal("list omitted or cached the independently scoped quota pool")
			}
		}
		return version
	}
	currentAuth, ok := manager.GetByID("quota.json")
	if !ok {
		t.Fatal("missing credential")
	}
	index := currentAuth.EnsureIndex()
	traffic := func(known string) coreauth.CredentialTrafficSnapshot {
		t.Helper()
		body := fmt.Sprintf(`{"ids":["unrecognized",%q],"quota_versions":{%q:%q}}`, index, index, known)
		ctx, w := newUsagePricingRequest(http.MethodPost, body)
		h.GetCredentialTraffic(ctx)
		var got struct {
			Items []coreauth.CredentialTrafficSnapshot `json:"items"`
		}
		if w.Code != http.StatusOK || w.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &got) != nil ||
			len(got.Items) != 1 || got.Items[0].ID != index ||
			bytes.Contains(w.Body.Bytes(), []byte("private=fixture")) {
			t.Fatal("credential traffic returned an invalid, unscoped or private response")
		}
		return got.Items[0]
	}
	listed := check(true, "")
	if idle := traffic(listed); !idle.QuotaUnchanged || idle.QuotaVersion != "" || idle.QuotaObservation != nil {
		t.Fatal("empty quota should stay unknown")
	}
	revision := manager.ManagementAuthCatalogRevision()
	executor.observe(http.Header{"X-Codex-Primary-Used-Percent": {"0"}, "Set-Cookie": {"private=fixture"}})
	if manager.ManagementAuthCatalogRevision() != revision {
		t.Fatal("quota observation invalidated the credential catalog cache")
	}
	// Legacy clients only request counters, even if the credential has observations.
	legacy, response := newUsagePricingRequest(http.MethodPost, fmt.Sprintf(`{"ids":[%q]}`, index))
	h.GetCredentialTraffic(legacy)
	if response.Code != http.StatusOK || !bytes.Contains(response.Body.Bytes(), []byte("rpm_60s")) || bytes.Contains(response.Body.Bytes(), []byte("quota_")) {
		t.Fatal("legacy traffic read received extra fields")
	}
	version := check(true, "0")
	first := traffic(listed)
	if first.QuotaEnabled == nil || !*first.QuotaEnabled || first.QuotaVersion != version || first.QuotaObservation == nil || len(first.QuotaObservation.Pools) != 1 ||
		first.QuotaObservation.Pools[0].Signals["X-Codex-Primary-Used-Percent"] != "0" {
		t.Fatal("live read lost a real zero")
	}
	if unchanged := traffic(first.QuotaVersion); !unchanged.QuotaUnchanged || unchanged.QuotaObservation != nil {
		t.Fatal("live read repeated an acknowledged quota")
	}
	executor.observe(http.Header{"X-Codex-Primary-Used-Percent": {"25"}})
	version = check(true, "25")
	if changed := traffic(first.QuotaVersion); changed.QuotaVersion != version || changed.QuotaVersion == first.QuotaVersion || changed.QuotaObservation == nil || len(changed.QuotaObservation.Pools) != 1 ||
		changed.QuotaObservation.Pools[0].Signals["X-Codex-Primary-Used-Percent"] != "25" {
		t.Fatal("traffic did not pick up updated quota")
	}
	next := *cfg
	next.Codex.ObserveQuota = false
	if err := h.SetConfig(&next); err != nil {
		t.Fatal(err)
	}
	manager.SetConfig(&next)
	version = check(false, "25")
	if off := traffic(first.QuotaVersion); off.QuotaEnabled == nil || *off.QuotaEnabled || off.QuotaVersion != version || off.QuotaObservation != nil {
		t.Fatal("disabled observation left a live balance")
	}
	current, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(current, original) {
		t.Fatal("passive observation or management reads changed the credential file")
	}
	if err := manager.Delete(coreauth.WithSkipPersist(t.Context()), "quota.json"); err != nil {
		t.Fatal(err)
	}
	registerAuthFilesPaginationTestAuth(t, manager, authDir, "quota.json", "codex", false, "", 0, false, "plus")
	executor.observe(http.Header{"X-Codex-Primary-Used-Percent": {"99"}})
	check(false, "")
}
