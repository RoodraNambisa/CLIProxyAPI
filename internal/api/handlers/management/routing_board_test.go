package management

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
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

func newBoardRouter(h *Handler) *gin.Engine {
	r := gin.New()
	r.Use(h.ConfigMutationMiddleware())
	r.POST("/routing/diagnostics", h.PreviewRouting)
	r.GET("/routing/diagnostics", h.GetRoutingDiagnostics)
	r.PATCH("/routing/credentials", h.ChangeRoutingCredentials)
	return r
}

func boardCall(r http.Handler, method string, payload any) *httptest.ResponseRecorder {
	data, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}
	endpoint := "/routing/diagnostics"
	if method == "PATCH" {
		endpoint = "/routing/credentials"
	}
	w := httptest.NewRecorder()
	req := httptest.NewRequest(method, endpoint, bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	return w
}

func readBoard(t *testing.T, r http.Handler, payload any) routingBoardResponse {
	t.Helper()
	w := boardCall(r, "POST", payload)
	var response routingBoardResponse
	if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &response) != nil {
		t.Fatalf("routing view: %d %s", w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "access-token-secret") || strings.Contains(w.Body.String(), "secret-marker") {
		t.Fatal("routing metadata leaked a key")
	}
	return response
}

func TestRoutingBoardPaginationAndStaleSnapshots(t *testing.T) {
	h, m, dir := newAuthFilesPaginationTestHandler(t, true)
	for i := range 11 {
		registerAuthFilesPaginationTestAuth(t, m, dir, fmt.Sprintf("credential-%02d.json", i), "codex", i == 0, "", 3, true, "plus")
	}
	r := newBoardRouter(h)
	first := readBoard(t, r, gin.H{})
	if first.Total != 11 || first.Page != nil || first.Snapshot == "" || len(first.Priorities) != 1 || len(first.Priorities[0].Rows) != 0 {
		t.Fatal("unpaged response", first)
	}
	reg := func(q gin.H) routingBoardResponse {
		q["snapshot"] = first.Snapshot
		q["priority"] = 3
		return readBoard(t, r, q)
	}
	page := reg(gin.H{"page": 2, "page_size": 4})
	if page.RoutingPreview != nil || page.Page == nil || len(page.Page.Items) != 4 || page.Page.Items[0].Name != "credential-04.json" {
		t.Fatal(page.Page)
	}
	hits := reg(gin.H{"search": "CREDENTIAL-10"}).Page
	if hits.Total != 1 || hits.Items[0].Name != "credential-10.json" {
		t.Fatal(hits)
	}
	if hits = reg(gin.H{"state": "blocked"}).Page; hits.Total != 1 || hits.Items[0].Reason != "disabled" {
		t.Fatal(hits)
	}
	registerAuthFilesPaginationTestAuth(t, m, dir, "new.json", "codex", false, "", 3, true, "")
	if reg(gin.H{}).Page.Total != 11 || readBoard(t, r, gin.H{}).Total != 12 {
		t.Fatal("snapshot drift")
	}
	for _, input := range []any{nil, gin.H{"page": -1}, gin.H{"page_size": 101}, gin.H{"api_key": "private"}, gin.H{"snapshot": first.Snapshot, "priority": 3, "model": "another"}, gin.H{"state": "unknown"}} {
		if w := boardCall(r, "POST", input); w.Code != 400 {
			t.Fatal(input, w.Code)
		}
	}
	for range 4 {
		readBoard(t, r, gin.H{})
	}
	if w := boardCall(r, "POST", gin.H{"snapshot": first.Snapshot, "priority": 3}); w.Code != 409 || !strings.Contains(w.Body.String(), "routing_snapshot_expired") {
		t.Fatal(w.Body.String())
	}
}

func TestRoutingBoardConditionalFileWrites(t *testing.T) {
	h, m, dir := newAuthFilesPaginationTestHandler(t, true)
	store := sdkauth.NewFileTokenStore()
	store.SetBaseDir(dir)
	m.SetStore(store)
	for i := range 2 {
		registerAuthFilesPaginationTestAuth(t, m, dir, fmt.Sprintf("file-%d.json", i), "codex", i == 1, "", 5, true, "plus")
	}
	r := newBoardRouter(h)
	page := readBoard(t, r, gin.H{"priority": 5}).Page
	changes := []coreauth.RoutingChange{}
	priority, zero := 0, 0
	for _, row := range page.Items {
		if row.Revision == "" {
			t.Fatalf("missing revision: %+v", row)
		}
		current, exists := m.RoutingTarget(row.Index)
		if !exists || row.Revision != coreauth.RoutingRevision(current) {
			t.Fatal("row revision differs from current credential")
		}
		changes = append(changes, coreauth.RoutingChange{Index: row.Index, Revision: row.Revision, Priority: &priority, Weight: &zero})
	}
	if len(changes) != 2 {
		t.Fatal(page)
	}
	invalid := append([]coreauth.RoutingChange(nil), changes...)
	invalid[1].Revision = "expired"
	if w := boardCall(r, "PATCH", routingBatch{"file", invalid}); w.Code != 409 {
		t.Fatal(w.Code, w.Body.String())
	}
	if current := readBoard(t, r, gin.H{"priority": 5}); current.Page.Total != 2 {
		t.Fatal("preflight partially applied")
	}
	// Concurrent browsers must never silently replace each other's routing values.
	batch := routingBatch{"file", changes}
	var wg sync.WaitGroup
	calls := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); calls <- boardCall(r, "PATCH", batch) }()
	}
	wg.Wait()
	close(calls)
	success := map[string]int{}
	for w := range calls {
		if w.Code == 409 {
			continue
		}
		var response struct {
			Items []routingWriteResult `json:"items"`
		}
		if (w.Code != 200 && w.Code != 207) || json.Unmarshal(w.Body.Bytes(), &response) != nil {
			t.Fatal(w.Code, w.Body.String())
		}
		for _, row := range response.Items {
			if row.Status == 200 {
				success[row.Index]++
			} else if row.Code != "routing_changed" {
				t.Fatal(row)
			}
		}
	}
	for i, change := range changes {
		if success[change.Index] != 1 {
			t.Fatalf("record %d written %d times", i, success[change.Index])
		}
		body, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("file-%d.json", i)))
		raw := map[string]any{}
		if err != nil || json.Unmarshal(body, &raw) != nil || raw["priority"] != float64(0) || raw["weight"] != float64(0) || raw["access_token"] != "access-token-secret" || raw["disabled"] != (i == 1) {
			t.Fatalf("persistence failed %d %v: %v", i, err, raw)
		}
	}
	if w := boardCall(r, "PATCH", batch); w.Code != 409 {
		t.Fatal(w.Code)
	}
}

func TestRoutingBoardChannelBatchOneConfigWrite(t *testing.T) {
	cfg := &config.Config{}
	for i := range 3 {
		cfg.CodexKey = append(cfg.CodexKey, config.CodexKey{APIKey: "secret-marker-" + strconv.Itoa(i), BaseURL: "https://example.invalid/v1", Priority: 4, APIManagement: config.APIManagement{ChannelName: "Channel " + strconv.Itoa(i)}})
	}
	h, r, path := boardWithAPIKeys(t, cfg)
	apply := 0
	h.SetRuntimeConfigApplier(func(context.Context, *config.Config) (config.RuntimeApplyResult, error) {
		apply++
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	page := readBoard(t, r, gin.H{"priority": 4}).Page
	if len(page.Items) != 3 {
		t.Fatalf("channels %+v", page)
	}
	priority, weight := -4, 12
	changes := []coreauth.RoutingChange{}
	for _, row := range page.Items {
		if row.Revision == "" || row.Kind != "api" || !strings.HasPrefix(row.Name, "Channel ") {
			t.Fatalf("API credential %+v", row)
		}
		changes = append(changes, coreauth.RoutingChange{Index: row.Index, Revision: row.Revision, Priority: &priority, Weight: &weight})
	}
	draft := readBoard(t, r, gin.H{"draft": changes, "priority": priority})
	if draft.Page.Total != 3 || apply != 0 {
		t.Fatal("draft caused a write or did not move channel")
	}
	batch := routingBatch{"api", changes}
	if w := boardCall(r, "PATCH", batch); w.Code != 200 || apply != 1 {
		t.Fatalf("config apply %d: %s", w.Code, w.Body.String())
	}
	if w := boardCall(r, "PATCH", batch); w.Code != 409 || apply != 1 {
		t.Fatalf("stale edit %d: %s", w.Code, w.Body.String())
	}
	loaded, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	for i, key := range loaded.CodexKey {
		if key.CredentialID != cfg.CodexKey[i].CredentialID || key.APIKey != cfg.CodexKey[i].APIKey || key.Priority != priority || key.Weight == nil || *key.Weight != weight {
			t.Fatalf("invalid persisted fields for channel %d", i)
		}
	}
}

func BenchmarkRoutingBoardPage(b *testing.B) {
	for _, count := range []int{10000, 100000} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			layer := &coreauth.RoutingLayer{Priority: 5}
			for i := range count {
				layer.Rows = append(layer.Rows, &coreauth.RoutingRow{Name: strconv.Itoa(i)})
			}
			view := &coreauth.RoutingPreview{Priorities: []*coreauth.RoutingLayer{layer}}
			query := routingBoardRequest{Priority: &layer.Priority, Page: 12, Size: 50}
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				if len(query.page(view).Items) != 50 {
					b.Fatal("page")
				}
			}
		})
	}
}

func boardWithAPIKeys(t *testing.T, cfg *config.Config) (*Handler, *gin.Engine, string) {
	t.Helper()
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
	t.Cleanup(m.TrafficController().Close)
	m.SetConfig(cfg)
	for _, a := range creds {
		if _, err = m.Register(coreauth.WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
	}

	h := &Handler{settings: configurationStore{draft: cfg, path: path}, authManager: m}
	t.Cleanup(h.credentialResources().routing.close)
	return h, newBoardRouter(h), path
}

func TestRoutingBoardChildExplicitZero(t *testing.T) {
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{
		Name: "compatible", BaseURL: "https://example.invalid", Priority: 7,
		Models:        []config.OpenAICompatibilityModel{{Name: "fixture"}},
		APIKeyEntries: []config.OpenAICompatibilityAPIKey{{APIKey: "sample-1"}, {APIKey: "sample-2"}},
	}}}
	h, r, path := boardWithAPIKeys(t, cfg)
	initial, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = h.SetConfig(initial); err != nil {
		t.Fatal(err)
	}
	h.SetRuntimeConfigApplier(func(_ context.Context, c *config.Config) (config.RuntimeApplyResult, error) {
		if v := c.OpenAICompatibility[0].APIKeyEntries[0].Priority; v == nil || *v != 0 {
			t.Fatal("missing priority at runtime")
		}
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	view := readBoard(t, r, gin.H{"priority": 7})
	first := cfg.OpenAICompatibility[0].APIKeyEntries[0].CredentialIndex
	var edits []coreauth.RoutingChange
	for _, row := range view.Page.Items {
		if row.Index == first {
			edits = append(edits, coreauth.RoutingChange{Index: row.Index, Revision: row.Revision, Priority: new(0)})
		}
	}
	if len(edits) != 1 || readBoard(t, r, gin.H{"priority": 0, "draft": edits}).Page.Total != 1 {
		t.Fatal("unexpected draft at priority zero")
	}
	w := boardCall(r, "PATCH", routingBatch{"api", edits})
	if w.Code != 200 {
		t.Fatalf("PATCH %d %s", w.Code, w.Body)
	}
	saved, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	parent := &saved.OpenAICompatibility[0]
	keys := parent.APIKeyEntries
	if saved.SourceETag == view.ConfigETag || parent.Priority != 7 || len(keys) != 2 || keys[0].Priority == nil || *keys[0].Priority != 0 || keys[1].Priority != nil {
		t.Fatal("child override lost or sibling changed on reload")
	}
	for i := range keys {
		if keys[i].CredentialID != cfg.OpenAICompatibility[0].APIKeyEntries[i].CredentialID {
			t.Fatal("credential identity changed")
		}
	}
}

func TestRoutingOverrideRoundTripExplicitOff(t *testing.T) {
	path := writeTestConfigFile(t)
	const source = `routing:
  session-affinity: true
  per-auth-concurrency: 8
  session-affinity-capacity-spillover: true
  priority-overrides:
    - priority: 5
      strategy: random
      extension: keep # marker
---
keep: 'unchanged'
`
	if err := os.WriteFile(path, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	h := &Handler{settings: configurationStore{path: path}}
	if err = h.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	h.SetRuntimeConfigApplier(func(context.Context, *config.Config) (config.RuntimeApplyResult, error) {
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	r := gin.New()
	r.Use(h.ConfigMutationMiddleware())
	r.PUT("/routing/priority-overrides", h.Settings().PutRoutingPriorityOverrides)
	raw := `{"value":[{"priority":5,"strategy":"random","per-auth-concurrency":0,"max-retry-credentials":0,"session-affinity-capacity-spillover":false,"queue":{"enabled":false},"subscription-overrides":[{"providers":["codex"],"per-auth-concurrency":0}]}]}`
	req := httptest.NewRequest("PUT", "/routing/priority-overrides", strings.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-Match", cfg.SourceETag)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatalf("PUT %d %s", w.Code, w.Body)
	}
	saved, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	rule := saved.Routing.PriorityOverrides[0]
	sub := rule.SubscriptionOverrides[0]
	if rule.PerAuthConcurrency == nil || *rule.PerAuthConcurrency != 0 || rule.SessionAffinityCapacitySpillover == nil || *rule.SessionAffinityCapacitySpillover || rule.Queue == nil || rule.Queue.Enabled || rule.MaxRetryCredentials == nil || *rule.MaxRetryCredentials != 0 || sub.PerAuthConcurrency == nil || *sub.PerAuthConcurrency != 0 {
		t.Fatal("lost explicit zero or false")
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Contains(after, []byte("extension: keep # marker")) || !bytes.HasSuffix(after, []byte(`---
keep: 'unchanged'
`)) {
		t.Fatalf("unrelated content lost: %v", err)
	}
}

func TestRoutingBoardSkipsUncommittedPolicy(t *testing.T) {
	path := writeTestConfigFile(t)
	if err := os.WriteFile(path, []byte("routing:\n  per-auth-request-limit: 3\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	m := coreauth.NewManager(nil, &coreauth.RoundRobinSelector{}, nil)
	defer m.TrafficController().Close()
	m.SetConfig(cfg)
	if _, err = m.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{ID: "offline.json", FileName: "offline.json", Provider: "claude", Status: coreauth.StatusActive}); err != nil {
		t.Fatal(err)
	}
	h := &Handler{settings: configurationStore{path: path}, authManager: m}
	if err = h.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	defer h.credentialResources().routing.close()
	r := newBoardRouter(h)
	r.PUT("/routing/per-auth-request-limit", h.Settings().PutRoutingPerAuthRequestLimit)
	prior := readBoard(t, r, gin.H{"priority": 0})
	if prior.ConfigETag == "" || prior.Page.Items[0].Limit != 3 {
		t.Fatal("fixture")
	}
	ready := make(chan struct{})
	release := make(chan struct{})
	h.SetRuntimeConfigApplier(func(ctx context.Context, c *config.Config) (config.RuntimeApplyResult, error) {
		m.SetConfig(c)
		if c.Routing.PerAuthRequestLimit == 9 {
			close(ready)
			<-release
			return config.RuntimeApplyResult{}, errors.New("simulated runtime failure after manager update")
		}
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	done := make(chan *httptest.ResponseRecorder, 1)
	req := httptest.NewRequest("PUT", "/routing/per-auth-request-limit", strings.NewReader("{\"value\":9}"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-Match", prior.ConfigETag)
	go func() { w := httptest.NewRecorder(); r.ServeHTTP(w, req); done <- w }()
	select {
	case <-ready:
	case w := <-done:
		t.Fatal("write failed early", w.Code, w.Body)
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("runtime callback not reached")
	}
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- boardCall(r, "POST", gin.H{"priority": 0}) }()
	var mixed *httptest.ResponseRecorder
	select {
	case mixed = <-result:
	case <-time.After(500 * time.Millisecond):
	}
	close(release)
	failed := <-done
	if failed.Code != 500 {
		t.Fatal("no rollback")
	}
	if mixed == nil {
		mixed = <-result
	}
	after := readBoard(t, r, gin.H{"priority": 0})
	if mixed.Code != 409 || after.Page.Items[0].Limit != 3 {
		t.Fatalf("read during write: HTTP %d, after rollback: %d", mixed.Code, after.Page.Items[0].Limit)
	}
}
func TestRoutingBoardNestedFiles(t *testing.T) {
	h, m, dir := routingStorageFixture(t)
	defer m.TrafficController().Close()
	if err := os.MkdirAll(filepath.Join(dir, "team"), 0700); err != nil {
		t.Fatal(err)
	}
	paths := []string{"top.json", "team/member.json"}
	original := []byte(`{"type":"claude","access_token":"offline-demo","priority":3}`)
	for _, file := range paths {
		if err := os.WriteFile(filepath.Join(dir, file), original, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	r := newBoardRouter(h)
	page := readBoard(t, r, gin.H{"priority": 3}).Page
	if len(page.Items) != 2 {
		t.Fatalf("loaded rows=%d", len(page.Items))
	}

	for _, row := range page.Items {
		writable := row.Name == "top.json"
		if writable != (row.Revision != "") || writable != row.WeightEditable {
			t.Errorf("unexpected edit capability: %+v", row)
		}
	}
}
func TestRoutingBoardFilteredDraft(t *testing.T) {
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{Name: "keyless-demo", BaseURL: "https://example.invalid", Priority: 7, Models: []config.OpenAICompatibilityModel{{Name: "fixture"}}}}, CodexKey: []config.CodexKey{{APIKey: "fake-demo-token", Priority: 4, BaseURL: "https://example.invalid"}}}
	_, r, path := boardWithAPIKeys(t, cfg)
	old := readBoard(t, r, gin.H{"priority": 7}).Page.Items[0]
	fresh := readBoard(t, r, gin.H{"priority": 4}).Page.Items[0]
	if old.WeightEditable || !fresh.WeightEditable {
		t.Fatal("invalid test fixture")
	}
	changes := []coreauth.RoutingChange{{Index: old.Index, Revision: old.Revision, Weight: new(1)}, {Index: fresh.Index, Revision: fresh.Revision, Priority: new(8)}}
	before, _ := os.ReadFile(path)
	d := boardCall(r, "POST", gin.H{"provider": "codex", "priority": 8, "draft": changes})
	w := boardCall(r, "PATCH", routingBatch{"api", changes})
	after, _ := os.ReadFile(path)

	if d.Code != 400 || w.Code != 400 || !bytes.Equal(before, after) {
		t.Error("hidden unsupported draft bypasses validation")
	}
}

func TestRoutingBoardCompareSharesGenerationAndSkipsCache(t *testing.T) {
	h, m, dir := newAuthFilesPaginationTestHandler(t, true)
	registerAuthFilesPaginationTestAuth(t, m, dir, "one.json", "codex", false, "", 3, true, "plus")
	r := newBoardRouter(h)
	initial := readBoard(t, r, gin.H{"priority": 3})
	row := initial.Page.Items[0]
	changes := []coreauth.RoutingChange{{Index: row.Index, Revision: row.Revision, Priority: new(6)}}
	next := readBoard(t, r, gin.H{"compare": true, "draft": changes})
	prev := next.Before
	if prev == nil || prev.First == nil || *prev.First != 3 || next.First == nil || *next.First != 6 || next.Snapshot != "" || prev.Snapshot != "" || prev.ConfigETag != next.ConfigETag || !next.AsOf.Equal(prev.AsOf) || prev.Keys == nil || prev.Providers == nil || prev.Models == nil {
		t.Fatalf("incomplete comparison: %+v and %+v", prev, next)
	}
	if h.credentialResources().routing.lookup(initial.Snapshot) == nil {
		t.Fatal("review displaced draft snapshot")
	}
	for _, raw := range []gin.H{{"compare": true}, {"compare": true, "priority": 3, "draft": changes}, {"compare": true, "snapshot": initial.Snapshot, "priority": 3}} {
		if w := boardCall(r, "POST", raw); w.Code != 400 {
			t.Errorf("accepted invalid comparison: %d", w.Code)
		}
	}
}
