package registry

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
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
	m, _, err := readCatalog(t.Context(), "http://catalog.test/models.json", proxy.URL, false)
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
