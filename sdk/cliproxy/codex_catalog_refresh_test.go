package cliproxy

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func TestCodexCatalogRefreshProtectsActiveCooldown(t *testing.T) {
	const changed = "gpt-5.6-terra"
	const cooling = "gpt-6.2-astra"
	const removed = "removed-catalog-fixture"
	ctx := auth.WithSkipPersist(t.Context())
	m := auth.NewManager(nil, nil, nil)
	cfg := &config.Config{}
	cfg.ForceModelPrefix = true
	s := &Service{cfg: cfg, coreManager: m}
	reg := registry.GetGlobalRegistry()
	for _, prefix := range []string{"", "catalog-fixture"} {
		a, err := m.Register(ctx, &auth.Auth{ID: t.Name() + "-" + prefix, Provider: "codex", Status: auth.StatusActive, Prefix: prefix, Attributes: map[string]string{"plan_type": "plus"}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { reg.UnregisterClient(a.ID) })
		s.registerModelsForAuth(a)
		m.MarkResult(ctx, auth.Result{AuthID: a.ID, Provider: a.Provider, Model: removed, Error: &auth.Error{HTTPStatus: http.StatusNotFound, Message: "retired model"}})
		delay := time.Minute
		m.MarkResult(ctx, auth.Result{AuthID: a.ID, Provider: a.Provider, Model: cooling, RetryAfter: &delay, Error: &auth.Error{HTTPStatus: http.StatusTooManyRequests, Message: "fixture"}})
	}
	// The prefixed route is advertised by its public ID, but execution feedback uses the upstream ID.
	const prefixed = "catalog-fixture/" + cooling
	reg.SuspendClientModel(t.Name()+"-catalog-fixture", prefixed, "unauthorized")
	before := m.List()
	for _, a := range before {
		if a.ModelStates[removed] == nil {
			t.Fatal("missing stale state fixture")
		}
		if state := a.ModelStates[cooling]; state == nil || !state.Unavailable || !state.NextRetryAfter.After(time.Now()) || !state.Quota.Exceeded {
			t.Fatal("fixture did not establish a quota cooldown")
		}
	}
	if reg.GetModelCount(prefixed) != 0 || !reg.ClientSupportsModel(t.Name()+"-catalog-fixture", prefixed) {
		t.Fatal("prefixed route is not suspended")
	}

	original := registry.GetCodexClientModelsJSON()
	var updated []byte
	for index, entry := range gjson.GetBytes(original, "models").Array() {
		if entry.Get("slug").Str == changed {
			var err error
			updated, err = sjson.SetBytes(original, "models."+strconv.Itoa(index)+".supports_reasoning_effort_updates", true)
			if err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if info := registry.LookupStaticModelInfo(changed); updated == nil || info == nil || info.SupportConfigurationUpdate {
		t.Fatal("expected a disabled effort flag in the embedded catalog")
	}
	path := filepath.Join(t.TempDir(), "client.json")
	if err := os.WriteFile(path, updated, 0600); err != nil {
		t.Fatal(err)
	}
	s.configureModelRefreshCallback()
	secondManager := auth.NewManagerWithIsolatedModels(nil, nil, nil)
	second := &Service{cfg: cfg, coreManager: secondManager}
	secondAuth, err := secondManager.Register(ctx, &auth.Auth{ID: t.Name() + "-", Provider: "codex", Status: auth.StatusActive, Attributes: map[string]string{"plan_type": "plus"}})
	if err != nil {
		t.Fatal(err)
	}
	second.registerModelsForAuth(secondAuth)
	second.configureModelRefreshCallback()
	t.Cleanup(func() {
		registry.ConfigureModelCatalogs(registry.CatalogSources{}, "", true)
		registry.RefreshModelCatalogs(context.Background(), "codex-catalog")
		second.stopModelRefresh()
		s.stopModelRefresh()
		registry.ConfigureModelCatalogs(registry.CatalogSources{}, "", false)
	})
	registry.ConfigureModelCatalogs(registry.CatalogSources{Codex: path}, "", true)
	registry.RefreshModelCatalogs(ctx, "codex-catalog")
	if info := secondManager.ModelDirectory().CodexCatalogForAttempt(secondAuth.ID).Model(changed, changed); info == nil || !info.SupportConfigurationUpdate {
		t.Fatal("secondary service missed the catalog refresh")
	}
	for _, a := range before {
		route := changed
		if a.Prefix != "" {
			route = a.Prefix + "/" + changed
		}
		info := reg.CodexCatalogForAttempt(a.ID).Model(route, changed)
		if info == nil || !info.SupportConfigurationUpdate {
			t.Fatalf("effort change did not reach %s", route)
		}
		current, ok := m.GetByID(a.ID)
		if !ok || current.RuntimeInstanceID() != a.RuntimeInstanceID() {
			t.Fatal("refresh replaced the credential")
		}
		if current.ModelStates[removed] != nil {
			t.Error("catalog refresh retained a removed model")
		}
		state := current.ModelStates[cooling]
		if state == nil || !state.Unavailable || !state.NextRetryAfter.Equal(a.ModelStates[cooling].NextRetryAfter) || !state.Quota.Exceeded {
			t.Errorf("catalog refresh lost the active cooldown for prefix %q", a.Prefix)
		}
	}
	if reg.GetModelCount(prefixed) != 0 {
		t.Error("catalog refresh removed a registry suspension")
	}

	// A deliberate credential rebind still resets transient state.
	for _, a := range before {
		if !s.refreshModelRegistrationForAuth(a) {
			t.Fatal("explicit rebind failed")
		}
		current, _ := m.GetByID(a.ID)
		if state := current.ModelStates[cooling]; state != nil && (state.Unavailable || !state.NextRetryAfter.IsZero() || state.Quota.Exceeded) {
			t.Error("explicit rebind kept a stale cooldown")
		}
	}
	if reg.GetModelCount(prefixed) != 1 {
		t.Error("explicit rebind left a suspended route")
	}
}

func TestCodexCatalogRefreshDuringConfigPublication(t *testing.T) {
	cfg := &config.Config{}
	s := &Service{cfg: cfg, coreManager: auth.NewManager(nil, nil, nil)}
	ctx := auth.WithSkipPersist(t.Context())
	a, err := s.coreManager.Register(ctx, &auth.Auth{ID: t.Name(), Provider: "codex", Status: auth.StatusActive, Prefix: "team"})
	if err != nil {
		t.Fatal(err)
	}
	reg := registry.GetGlobalRegistry()
	t.Cleanup(func() { reg.UnregisterClient(a.ID) })
	s.ensureExecutorsForAuth(a)
	forced := &config.Config{}
	forced.ForceModelPrefix = true
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 256 {
			for _, next := range []*config.Config{cfg, forced} {
				s.cfgMu.Lock()
				s.cfg = next
				s.cfgMu.Unlock()
				runtime.Gosched()
			}
		}
	})
	for range 8 {
		if applied, err := s.refreshCatalogRegistration(ctx, a, true); err != nil || !applied {
			t.Errorf("catalog refresh: applied=%t, err=%v", applied, err)
		}
	}
	wg.Wait()
	if applied, err := s.refreshCatalogRegistration(ctx, a, true); err != nil || !applied {
		t.Fatalf("final catalog refresh: applied=%t, err=%v", applied, err)
	}
	if !reg.ClientSupportsModel(a.ID, "team/gpt-5.6-terra") || reg.ClientSupportsModel(a.ID, "gpt-5.6-terra") {
		t.Fatal("catalog refresh did not use the published prefix policy")
	}
}
