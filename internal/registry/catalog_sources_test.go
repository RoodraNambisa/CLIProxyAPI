package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/tidwall/gjson"
)

func TestCatalogSourceValidationAndProxy(t *testing.T) {
	for _, source := range []string{"relative/file", "ftp://test.invalid/list", "https://user:secret@test.invalid", "http://"} {
		if (CatalogSources{Codex: source}).Validate() == nil {
			t.Errorf("accepted unsupported URL")
		}
	}
	var count atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Host != "catalog.test" {
			t.Errorf("unexpected proxy target")
		}
		count.Add(1)
		_, _ = w.Write(embeddedModelsJSON)
	}))
	defer proxy.Close()
	m, _, err := readCatalog(t.Context(), "http://catalog.test/models.json", proxy.URL, ordinaryCatalog, "url")
	if err != nil || count.Load() != 1 || len(m.CodexPro) == 0 {
		t.Fatalf("proxy refresh: %v", err)
	}
}
func TestCatalogSourceReadAndStateIsolation(t *testing.T) {
	before, rev := GetCodexClientModelsSnapshot()
	path := filepath.Join(t.TempDir(), "models.json")
	if err := os.WriteFile(path, before, 0600); err != nil {
		t.Fatal(err)
	}
	controller := catalogController{sources: CatalogSources{Codex: path}, local: true}
	controller.refresh(t.Context(), clientCatalog, "test")
	first := controller.states[1]
	if first.Error != "" || first.Source != "file" || first.UpdatedAt == nil || first.Changed {
		t.Fatal(first)
	}
	if err := os.WriteFile(path, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	controller.refresh(t.Context(), clientCatalog, "test")
	data, current := GetCodexClientModelsSnapshot()
	if controller.states[1].Error == "" || controller.states[1].UpdatedAt != first.UpdatedAt || !bytes.Equal(data, before) || current != rev {
		t.Fatal("failed refresh replaced valid state")
	}
	if sources, kind := controller.targets(0); len(sources) != 0 || kind != "embedded" {
		t.Fatal("local mode made a network request")
	}
}
func TestCatalogSourceRejectsLateResult(t *testing.T) {
	start, finish := make(chan struct{}), make(chan struct{})
	body := modifiedClientCatalog(t, func(p *codexClientModelsPayload) { p.Models[0]["display_name"] = "stale" })
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { close(start); <-finish; _, _ = w.Write(body) }))
	defer upstream.Close()
	controller := catalogController{sources: CatalogSources{Codex: upstream.URL}}
	_, rev := GetCodexClientModelsSnapshot()
	done := make(chan struct{})
	go func() { controller.refresh(context.Background(), clientCatalog, "test"); close(done) }()
	<-start
	controller.Lock()
	controller.epoch++
	controller.Unlock()
	close(finish)
	<-done
	if _, v := GetCodexClientModelsSnapshot(); v != rev || controller.states[1].UpdatedAt != nil {
		t.Fatal("outdated source was published")
	}
}

func TestDevinCatalogSourceIsolation(t *testing.T) {
	old, _ := GetDevinModelsSnapshot()
	t.Cleanup(func() { _, _ = loadDevinModelsFromBytes(old, "restore") })
	path := filepath.Join(t.TempDir(), "devin.json")
	sample := []byte(`{"devin":[{"id":"devin/isolated-example"}]}`)
	if err := os.WriteFile(path, sample, 0600); err != nil {
		t.Fatal(err)
	}
	c := catalogController{local: true}
	if sources, kind := c.targets(devinCatalog); len(sources) != 0 || kind != "embedded" {
		t.Fatal("local mode used remote defaults")
	}
	c.sources.Devin = path
	c.refresh(t.Context(), devinCatalog, "test")
	if !bytes.Equal(sample, GetDevinModelsJSON()) || !c.states[devinCatalog].Changed || c.states[devinCatalog].Source != "file" {
		t.Fatal(c.states[devinCatalog])
	}
	if err := os.WriteFile(path, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	c.refresh(t.Context(), devinCatalog, "test")
	if c.states[devinCatalog].Error == "" || !bytes.Equal(sample, GetDevinModelsJSON()) {
		t.Fatal("invalid Devin source replaced the active catalog")
	}
}

func TestAstraEffortUpdatesInEmbeddedAndRefreshedCatalogs(t *testing.T) {
	const model = "gpt-6.3-astra"
	if !gjson.GetBytes(codexClientModelsJSON, `models.#(slug=="gpt-6.3-astra").supports_reasoning_effort_updates`).Bool() {
		t.Fatal("missing client declaration")
	}
	var tiers map[string][]map[string]any
	if err := json.Unmarshal(embeddedModelsJSON, &tiers); err != nil {
		t.Fatal(err)
	}
	for _, tier := range []string{"codex-team", "codex-plus", "codex-pro"} {
		found := false
		for i, m := range tiers[tier] {
			if m["id"] != model {
				continue
			}
			found = true
			if m["support_configuration_update"] != true {
				t.Errorf("missing %s declaration", tier)
			}
			switch tier {
			case "codex-team":
				delete(m, "support_configuration_update")
				// The model is not guaranteed to be the first entry.
				items := tiers[tier]
				items[i], items[len(items)-1] = items[len(items)-1], items[i]
			case "codex-plus":
				m["support_configuration_update"] = false
			case "codex-pro":
				delete(m, "support_configuration_update")
				m["SUPPORT_CONFIGURATION_UPDATE"] = false
			}
			break
		}
		if !found {
			t.Fatalf("missing %s model", tier)
		}
	}
	data, err := json.Marshal(tiers)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(data)
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "models.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		source, kind string
		infer        bool
	}{
		{server.URL, "default", true},
		{server.URL, "url", false},
		{path, "file", false},
	} {
		parsed, _, err := readCatalog(t.Context(), tc.source, "", ordinaryCatalog, tc.kind)
		if err != nil {
			t.Fatal(err)
		}
		for _, tier := range []struct {
			models []*ModelInfo
			want   bool
		}{{parsed.CodexTeam, tc.infer}, {parsed.CodexPlus, false}, {parsed.CodexPro, false}} {
			for _, m := range tier.models {
				if m.ID == model && m.SupportConfigurationUpdate != tier.want {
					t.Errorf("%s: effort updates=%v, want %v", tc.kind, m.SupportConfigurationUpdate, tier.want)
				}
			}
		}
	}
}
