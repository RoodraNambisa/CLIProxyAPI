package management

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"strconv"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/tidwall/gjson"
)

func usageMemoryRouter(t *testing.T, source string) (*Handler, http.Handler) {
	t.Helper()
	t.Setenv("WRITABLE_PATH", t.TempDir())
	h, router := configFieldRouter(t, source, false)
	group := router.Group(configFieldPrefix, h.Middleware(), h.ConfigMutationMiddleware())
	group.GET("/usage/storage-config", h.GetUsageStorageConfig)
	group.PUT("/usage/storage-config", h.PutUsageStorageConfig)
	group.PATCH("/usage/storage-config", h.PutUsageStorageConfig)
	group.GET("/storage/history", h.GetStorageHistory)
	return h, router
}

func TestUsageMemoryManagementReadWrite(t *testing.T) {
	const source = "usage-statistics-enabled: true\nusage-statistics-persistence-enabled: false\nusage-statistics-detail-retention-days: 14 # disk\nlogs-retention-days: 8\nfuture: keep\n"
	h, router := usageMemoryRouter(t, source+configFieldTail)
	checkReads := func(rows, days int) {
		t.Helper()
		for _, path := range []string{"/config", "/usage/storage-config", "/storage/history"} {
			resp := configFieldRequest(router, "GET", path, "")
			if resp.Code != http.StatusOK {
				t.Fatalf("%s: %d %s", path, resp.Code, resp.Body)
			}
			body := gjson.ParseBytes(resp.Body.Bytes())
			rowsKey, daysKey := "usage-statistics-memory-max-details", "usage-statistics-memory-retention-days"
			if path == "/config" && body.Get("usage-memory-retention-supported").Type != gjson.True {
				t.Fatal("missing memory retention capability")
			}
			if path == "/storage/history" {
				rowsKey, daysKey = "usage.memory_max_details", "usage.memory_retention_days"
				if body.Get("usage.persistence_enabled").Type != gjson.False || body.Get("usage.detail_retention_days").Int() != 14 || body.Get("logs.retention_days").Int() != 8 {
					t.Fatal("disk settings changed")
				}
			}
			if body.Get(rowsKey).Raw != strconv.Itoa(rows) || body.Get(daysKey).Raw != strconv.Itoa(days) {
				t.Fatalf("%s: limits = %s, %s, want %d, %d", path, body.Get(rowsKey).Raw, body.Get(daysKey).Raw, rows, days)
			}
		}
	}
	checkReads(1_000_000, 0)
	if h.currentConfig().UsageStatisticsMemoryMaxDetails != 0 {
		t.Fatal("GET modified the published snapshot")
	}
	echo := configFieldRequest(router, "GET", "/usage/storage-config", "")
	requireConfigFieldStatus(t, configFieldRequest(router, "PUT", "/usage/storage-config", echo.Body.String()), http.StatusOK)
	if data, err := os.ReadFile(h.configFilePath); err != nil || bytes.Contains(data, []byte("usage-statistics-memory-")) {
		t.Fatal("round-trip wrote implicit memory defaults")
	}
	var applied *config.Config
	h.SetRuntimeConfigApplier(func(_ context.Context, cfg *config.Config) (config.RuntimeApplyResult, error) {
		applied = cfg
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	for _, tc := range []struct {
		method, path, body string
		rows, days         int
	}{
		{"PATCH", "/usage/storage-config", `{"usage-statistics-memory-retention-days":36500}`, 1_000_000, 36500},
		{"PUT", "/usage/storage-config", `{"usage-statistics-memory-max-details":2147483647}`, 2147483647, 36500},
		{"PATCH", "/usage/storage-config", `{"usage-statistics-memory-max-details":0,"usage-statistics-memory-retention-days":0}`, 1_000_000, 0},
		{"PATCH", "/config", `{"usage-statistics-memory-max-details":1,"usage-statistics-memory-retention-days":7}`, 1, 7},
		{"DELETE", "/config/usage-statistics-memory-max-details", "", 1_000_000, 7},
	} {
		applied = nil
		resp := configFieldRequest(router, tc.method, tc.path, tc.body, h.currentConfig().SourceETag)
		requireConfigFieldStatus(t, resp, http.StatusOK)
		data, err := os.ReadFile(h.configFilePath)
		if err != nil || !bytes.HasSuffix(data, []byte(configFieldTail)) || !bytes.Contains(data, []byte("14 # disk")) || !bytes.Contains(data, []byte("future: keep")) {
			t.Fatalf("lost unrelated configuration: %v\n%s", err, data)
		}
		saved, err := config.ParseConfigBytes(data)
		if err != nil {
			t.Fatal(err)
		}
		for _, cfg := range []*config.Config{applied, h.currentConfig(), saved} {
			rows, days := cfg.UsageMemoryLimits()
			if rows != tc.rows || days != tc.days || cfg.UsageStatisticsPersistence() || !cfg.UsageStatisticsEnabled || cfg.SourceETag != resp.Header().Get("ETag") {
				t.Fatalf("%s %s: inconsistent limits or version after update", tc.method, tc.path)
			}
		}
		checkReads(tc.rows, tc.days)
	}
}

func TestUsageMemoryManagementRejectsInvalidUpdates(t *testing.T) {
	const source = "usage-statistics-memory-max-details: 42\nusage-statistics-memory-retention-days: 3\n"
	h, router := usageMemoryRouter(t, source)
	h.SetRuntimeConfigApplier(func(context.Context, *config.Config) (config.RuntimeApplyResult, error) {
		t.Fatal("invalid settings reached the runtime")
		return config.RuntimeApplyResult{}, nil
	})
	for _, entry := range []string{
		`"usage-statistics-memory-max-details":-1`, `"usage-statistics-memory-max-details":2147483648`,
		`"usage-statistics-memory-retention-days":-1`, `"usage-statistics-memory-retention-days":36501`,
		`"usage-statistics-memory-max-details":1.5`, `"usage-statistics-memory-retention-days":"1"`,
		`"usage-statistics-memory-retention-days":null`, `"usage-statistics-memory-max-details":false`,
	} {
		body := `{"usage-statistics-persistence-enabled":false,` + entry + "}"
		resp := configFieldRequest(router, "PATCH", "/usage/storage-config", body)
		if resp.Code != http.StatusBadRequest {
			t.Errorf("%s: got %d, want 400", entry, resp.Code)
		}
		requireConfigFieldStatus(t, configFieldRequest(router, "PATCH", "/config", body), http.StatusUnprocessableEntity)
	}
	requireConfigFieldStatus(t, configFieldRequest(router, "PUT", "/config.yaml", "usage-statistics-memory-retention-days: 1.5\n"), http.StatusUnprocessableEntity)
	if data, err := os.ReadFile(h.configFilePath); err != nil || string(data) != source || !h.cfg.UsageStatisticsPersistence() || h.cfg.UsageStatisticsMemoryMaxDetails != 42 || h.cfg.UsageStatisticsMemoryRetentionDays != 3 {
		t.Fatal("rejected update modified storage settings")
	}
}

func TestUsageMemoryManagementRollback(t *testing.T) {
	const source = "usage-statistics-memory-max-details: 22 # original\n"
	h, router := usageMemoryRouter(t, source)
	var rows int
	h.SetRuntimeConfigApplier(func(_ context.Context, cfg *config.Config) (config.RuntimeApplyResult, error) {
		rows, _ = cfg.UsageMemoryLimits()
		if rows == 11 {
			return config.RuntimeApplyResult{}, errors.New("fixture apply failure")
		}
		return config.RuntimeApplyResult{Applied: true}, nil
	})
	resp := configFieldRequest(router, "PUT", "/usage/storage-config", `{"usage-statistics-memory-max-details":11}`)
	requireConfigFieldStatus(t, resp, http.StatusInternalServerError)
	if data, err := os.ReadFile(h.configFilePath); err != nil || string(data) != source || rows != 22 || h.currentConfig().UsageStatisticsMemoryMaxDetails != 22 || h.cfg.UsageStatisticsMemoryMaxDetails != 22 {
		t.Fatal("failed apply did not restore memory limits and original YAML")
	}
}
