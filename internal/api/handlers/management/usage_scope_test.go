package management

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

type rotatingArchive struct {
	*bytes.Reader
	rotate func()
}

func (r *rotatingArchive) Read(p []byte) (int, error) {
	if r.rotate != nil {
		fn := r.rotate
		r.rotate = nil
		fn()
	}
	return r.Reader.Read(p)
}

func TestUsageImportRetiresWhenStoreChangesWhileReading(t *testing.T) {
	source, stats, _ := newUsageHandlerForTest(t)
	stats.Record(t.Context(), coreusage.Record{Model: "fixture", Detail: coreusage.Detail{TotalTokens: 1}})
	out, response := newUsageRequestContext("/usage/export")
	source.UsageReports().ExportUsageStatistics(out)
	if response.Code != 200 {
		t.Fatalf("export failed: %d", response.Code)
	}
	h, prior, _ := newUsageHandlerForTest(t)
	current := usage.NewRequestStatistics()
	c, w := newUsageRequestContext("/usage/import")
	input := &rotatingArchive{Reader: bytes.NewReader(response.Body.Bytes()), rotate: func() { h.SetUsageStatistics(current) }}
	c.Request = httptest.NewRequest(http.MethodPost, "/usage/import", input)
	h.ImportUsageStatistics(c)
	if w.Code != http.StatusConflict {
		t.Fatalf("import from retired store got %d, want conflict", w.Code)
	}
	if prior.Meta().TotalRequests != 0 || current.Meta().TotalRequests != 0 {
		t.Error("late import altered a statistics store")
	}
}

func TestUsageReportCannotRepublishAfterRebind(t *testing.T) {
	h, stats, manager := newUsageHandlerForTest(t)
	index := registerUsageAuthForTest(t, manager, "local", "local.json", "codex", "before", "before@example.invalid")
	stats.Record(t.Context(), coreusage.Record{APIKey: "fixture", AuthIndex: index, Model: "sample"})
	routes := h.UsageReports()
	old := routes.open()
	next := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	registerUsageAuthForTest(t, next, "local", "local.json", "codex", "after", "after@example.invalid")
	h.SetAuthManager(next)
	h.SetUsageStatistics(usage.NewRequestStatistics())
	current := routes.open()
	if current.directory != next || current.stats == stats || current.caches == old.caches {
		t.Fatal("did not capture current report owner")
	}
	if _, err := old.cachedUsageAuthRows(t.Context(), usage.TimeRange{}, nil, usageAuthPageQuery{}); err != nil {
		t.Fatal(err)
	}
	if old.usageAuthInfoByIndex()[index].Label != "before" || current.usageAuthInfoByIndex()[index].Label != "after" {
		t.Fatal("same index selected the wrong report owner")
	}
	if current.caches.pagination.lru != nil {
		t.Fatal("old read repopulated live cache")
	}
}

func TestUsageImportRefusesRoundTripRebinding(t *testing.T) {
	h, original, _ := newUsageHandlerForTest(t)
	target := h.usage.importTarget()
	h.SetUsageStatistics(usage.NewRequestStatistics())
	h.SetUsageStatistics(original)
	if _, err := h.usage.importArchive(target, usage.StatisticsSnapshot{}); err != errUsageStoreChanged {
		t.Fatalf("original pointer revived after switch: %v", err)
	}
}

func TestUsageRebindReleasesOldCatalogAndPagination(t *testing.T) {
	h, _, manager := newUsageHandlerForTest(t)
	registerUsageAuthForTest(t, manager, "old", "old.json", "codex", "old", "first@example.invalid")
	c, w := newUsageRequestContext("/usage/auths?paged=true&page=1&page_size=1")
	h.UsageReports().GetUsageAuthSummaries(c)
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	h.usageReport().usageAuthInfoByIndex()
	old := h.usageReport()
	if old.caches.pagination.lru == nil || old.caches.catalog.infos == nil {
		t.Fatal("missing populated cache")
	}
	h.SetUsageStatistics(usage.NewRequestStatistics())
	h.SetAuthManager(coreauth.NewManagerWithIsolatedModels(nil, nil, nil))
	if old.caches == h.usageReport().caches || h.usage.views.catalog.infos != nil || h.usage.views.pagination.lru != nil {
		t.Fatal("retired manager or statistics store is still reachable through page caches")
	}
}
