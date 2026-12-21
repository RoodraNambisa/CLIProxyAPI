package management

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	sdkauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func routingStorageFixture(t *testing.T) (*Handler, *coreauth.Manager, string) {
	t.Helper()
	dir := t.TempDir()
	cfg := &config.Config{AuthDir: dir}
	store := sdkauth.NewFileTokenStore()
	store.SetBaseDir(dir)
	m := coreauth.NewManager(store, nil, nil)
	m.SetConfig(cfg)
	h := &Handler{settings: configurationStore{draft: cfg}, authManager: m}
	t.Cleanup(h.credentialResources().routing.close)
	return h, m, dir
}

func TestRoutingPreviewParityExternalFile(t *testing.T) {
	h, m, dir := routingStorageFixture(t)
	r := newBoardRouter(h)
	registerAuthFilesPaginationTestAuth(t, m, dir, "route.json", "codex", false, "", 3, true, "")
	row := readBoard(t, r, gin.H{"priority": 3}).Page.Items[0]
	a, _ := m.GetByID("route.json")
	path := filepath.Join(dir, "route.json")
	payload, _ := json.Marshal(gin.H{"type": "codex", "priority": 8, "access_token": "fake-after"})
	if err := os.WriteFile(path, payload, 0600); err != nil {
		t.Fatal(err)
	}
	p := 7
	w := boardCall(r, "PATCH", routingBatch{"file", []coreauth.RoutingChange{{Index: row.Index, Revision: row.Revision, Priority: &p}}})
	data, _ := os.ReadFile(path)
	var md map[string]any
	_ = json.Unmarshal(data, &md)
	t.Logf("source hash=%v result=%d on disk=%v", a.Attributes[coreauth.SourceHashAttributeKey] != "", w.Code, md["priority"])
	if w.Code != 207 && w.Code != 409 || md["priority"] != float64(8) || md["access_token"] != "fake-after" {
		t.Error("overwrote external file")
	}
}

func TestRoutingPreviewParityBoardEmpty(t *testing.T) {
	h, m, _ := routingStorageFixture(t)
	m.SetConfig(&config.Config{Routing: config.RoutingConfig{PriorityOverrides: []config.RoutingPriorityOverride{{Priority: 7, Strategy: "random"}}}})
	page := readBoard(t, newBoardRouter(h), gin.H{"priority": 7}).Page
	b, _ := json.Marshal(page)
	t.Log(string(b))
	if page.Items == nil {
		t.Error("nil page")
	}
}

func TestRoutingPreviewParityBoardSwap(t *testing.T) {
	h, m, d := routingStorageFixture(t)
	registerAuthFilesPaginationTestAuth(t, m, d, "old.json", "codex", false, "", 3, true, "")
	r := newBoardRouter(h)
	s := readBoard(t, r, gin.H{}).Snapshot
	h.SetAuthManager(coreauth.NewManager(nil, nil, nil))
	w := boardCall(r, "POST", gin.H{"priority": 3, "snapshot": s})
	if w.Code != 409 || strings.Contains(w.Body.String(), "old.json") {
		t.Error("read previous manager snapshot")
	}
}

func TestRoutingPreviewParityReloadConcurrency(t *testing.T) {
	h, m, _ := routingStorageFixture(t)
	r := newBoardRouter(h)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 300 {
			h.SetAuthManager(m)
		}
	}()
	for range 30 {
		w := boardCall(r, "POST", gin.H{})
		if w.Code != 200 {
			t.Fatal(w.Code)
		}
	}
	wg.Wait()
}

func TestRoutingPreviewParityRollback(t *testing.T) {
	cfg := &config.Config{}
	for i := range 3 {
		cfg.CodexKey = append(cfg.CodexKey, config.CodexKey{APIKey: "secret-marker-" + strconv.Itoa(i), BaseURL: "https://example.invalid/v1", Priority: 4, APIManagement: config.APIManagement{ChannelName: "Channel " + strconv.Itoa(i)}})
	}
	if _, err := synthesizer.PrepareManagedCredentials(cfg); err != nil {
		t.Fatal(err)
	}
	path := writeTestConfigFile(t)
	if err := config.SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	creds, err := synthesizer.NewConfigSynthesizer().Synthesize(&synthesizer.SynthesisContext{Config: cfg, Now: time.Now(), IDGenerator: synthesizer.NewStableIDGenerator()})
	if err != nil {
		t.Fatal(err)
	}
	m := coreauth.NewManager(nil, &coreauth.RoundRobinSelector{}, nil)
	m.SetConfig(cfg)
	for _, a := range creds {
		if _, err = m.Register(coreauth.WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
	}
	h := &Handler{settings: configurationStore{draft: cfg, path: path}, authManager: m}
	defer h.credentialResources().routing.close()
	apply := 0
	h.SetRuntimeConfigApplier(func(context.Context, *config.Config) (config.RuntimeApplyResult, error) {
		apply++
		if apply == 1 {
			return config.RuntimeApplyResult{}, errors.New("fixture-sensitive-marker")
		}
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	r := newBoardRouter(h)
	row := readBoard(t, r, gin.H{"priority": 4}).Page.Items[0]
	priority := 2
	w := boardCall(r, "PATCH", routingBatch{"api", []coreauth.RoutingChange{{Index: row.Index, Revision: row.Revision, Priority: &priority}}})
	reloaded, err := config.LoadConfig(path)
	if err != nil || apply != 2 || w.Code != 500 || reloaded.CodexKey[0].Priority != 4 {
		t.Fatal("rollback", apply, err, w.Code)
	}
	if strings.Contains(w.Body.String(), "fixture-sensitive-marker") {
		t.Error("rollback error exposed raw sensitive marker")
	}
}

func TestRoutingPreviewParityPlainReplacement(t *testing.T) {
	h, m, dir := routingStorageFixture(t)
	if err := m.ConfigureFillOrder(filepath.Join(dir, "config.yaml")); err != nil {
		t.Fatal(err)
	}
	defer m.CloseFillOrder()
	registerAuthFilesPaginationTestAuth(t, m, dir, "route.json", "claude", false, "", 3, true, "")
	if err := m.InitializeFillOrder(); err != nil {
		t.Fatal(err)
	}
	r := newBoardRouter(h)
	old := readBoard(t, r, gin.H{"priority": 3}).Page.Items[0]
	a, _ := m.GetByID("route.json")
	prev := a.RuntimeInstanceID()
	a.Metadata["access_token"] = "second-fixture"
	a.Metadata["email"] = "other@example.invalid"
	b, err := m.Register(t.Context(), a)
	if err != nil || b.RuntimeInstanceID() == prev {
		t.Fatal("replacement failed", err)
	}
	fresh := readBoard(t, r, gin.H{"priority": 3}).Page.Items[0]
	priority := 7
	w := boardCall(r, "PATCH", routingBatch{"file", []coreauth.RoutingChange{{Index: old.Index, Revision: old.Revision, Priority: &priority}}})
	data, _ := os.ReadFile(filepath.Join(dir, "route.json"))
	var md map[string]any
	_ = json.Unmarshal(data, &md)
	t.Logf("changed runtime=%t same revision=%t status=%d replaced priority=%v", prev != b.RuntimeInstanceID(), old.Revision == fresh.Revision, w.Code, md["priority"])
	if w.Code != 409 || old.Revision == fresh.Revision || md["priority"] != float64(3) {
		t.Error("old page altered replacement")
	}
}

func TestRoutingPreviewParityAnonymousWeight(t *testing.T) {
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{Name: "review-open", BaseURL: "https://example.invalid/v1", Priority: 4, Models: []config.OpenAICompatibilityModel{{Name: "probe"}}}}}
	if _, err := synthesizer.PrepareManagedCredentials(cfg); err != nil {
		t.Fatal(err)
	}
	path := writeTestConfigFile(t)
	if err := config.SaveConfigPreserveComments(path, cfg); err != nil {
		t.Fatal(err)
	}
	creds, err := synthesizer.NewConfigSynthesizer().Synthesize(&synthesizer.SynthesisContext{Config: cfg, Now: time.Now(), IDGenerator: synthesizer.NewStableIDGenerator()})
	if err != nil {
		t.Fatal(err)
	}
	m := coreauth.NewManager(nil, &coreauth.RoundRobinSelector{}, nil)
	m.SetConfig(cfg)
	for _, a := range creds {
		if _, err = m.Register(coreauth.WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
	}
	h := &Handler{settings: configurationStore{draft: cfg, path: path}, authManager: m}
	defer h.credentialResources().routing.close()
	r := newBoardRouter(h)
	pg := readBoard(t, r, gin.H{"priority": 4}).Page
	if len(pg.Items) != 1 {
		t.Fatal("fixture", len(pg.Items))
	}
	row := pg.Items[0]
	weight := 0
	changes := []coreauth.RoutingChange{{Index: row.Index, Revision: row.Revision, Weight: &weight}}
	d := boardCall(r, "POST", gin.H{"priority": 4, "draft": changes})
	w := boardCall(r, "PATCH", routingBatch{"api", changes})
	t.Logf("draft=%d commit=%d", d.Code, w.Code)
	if row.WeightEditable || d.Code != 400 || w.Code != 400 {
		t.Error("draft accepted an unsupported change")
	}
}
