package management

import (
	"bytes"
	"context"
	"encoding/json"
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
	apply := 0
	h := &Handler{cfg: cfg, authManager: m, configFilePath: path}
	h.SetRuntimeConfigApplier(func(context.Context, *config.Config) (config.RuntimeApplyResult, error) {
		apply++
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	r := newBoardRouter(h)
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
