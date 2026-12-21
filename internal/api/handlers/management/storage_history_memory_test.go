package management

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"reflect"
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
	group.GET("/usage/storage-config", h.Settings().GetUsageStorageConfig)
	group.PUT("/usage/storage-config", h.Settings().PutUsageStorageConfig)
	group.PATCH("/usage/storage-config", h.Settings().PutUsageStorageConfig)
	group.GET("/storage/history", h.GetStorageHistory)
	return h, router
}

func TestObservabilityDefaultsAndStorageEndpoints(t *testing.T) {
	const defaults = `{
		"request-log":false, "request-error-log":false,
		"request-log-retention":{"max-total-size-mb":1024,"days":0},
		"logs-max-total-size-mb":2048, "logs-retention-days":0,
		"usage-statistics-persistence-enabled":false,
		"usage-statistics-detail-retention-days":0, "usage-statistics-max-storage-megabytes":512
	}`
	h, r := usageMemoryRouter(t, "usage-statistics-enabled: true\n"+configFieldTail)
	h.SetLogDirectory(t.TempDir())
	get := func(path string) gjson.Result {
		t.Helper()
		w := configFieldRequest(r, "GET", path, "")
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s: %d", path, w.Code)
		}
		return gjson.ParseBytes(w.Body.Bytes())
	}
	write := func(method, path, data string) {
		t.Helper()
		requireConfigFieldStatus(t, configFieldRequest(r, method, path, data, h.currentConfig().SourceETag), 200)
	}
	check := func(enabled bool, requestMB, requestDays, logMB, logDays, usageMB, usageDays int) {
		t.Helper()
		snapshot := get("/config")
		if !reflect.DeepEqual(snapshot.Get("observability-defaults").Value(), gjson.Parse(defaults).Value()) {
			t.Fatalf("wrong defaults: %s", snapshot.Get("observability-defaults").Raw)
		}
		if snapshot.Get("request-log").Raw != "false" || snapshot.Get("request-error-log").Raw != "false" || snapshot.Get("usage-statistics-enabled").Raw != "true" {
			t.Fatal("effective request or collection switches changed")
		}
		storage, history := get("/usage/storage-config"), get("/storage/history")
		logs := diskJSON(t, h.Logs().GetLogsStatus, "/logs/status", "")
		for _, body := range []gjson.Result{snapshot, storage} {
			if body.Get("usage-statistics-persistence-enabled").Raw != strconv.FormatBool(enabled) ||
				body.Get("usage-statistics-detail-retention-days").Raw != strconv.Itoa(usageDays) ||
				body.Get("usage-statistics-max-storage-megabytes").Raw != strconv.Itoa(usageMB) ||
				body.Get("usage-statistics-memory-max-details").Raw != "1000000" || body.Get("usage-statistics-memory-retention-days").Raw != "0" {
				t.Fatal("inconsistent usage limits")
			}
		}
		if history.Get("usage.persistence_enabled").Raw != strconv.FormatBool(enabled) ||
			history.Get("usage.detail_retention_days").Raw != strconv.Itoa(usageDays) || history.Get("usage.max_storage_megabytes").Raw != strconv.Itoa(usageMB) ||
			history.Get("logs.retention_days").Raw != strconv.Itoa(logDays) || history.Get("logs.max_total_size_mb").Raw != strconv.Itoa(logMB) {
			t.Fatal("inconsistent storage history")
		}
		if snapshot.Get("request-log-retention.days").Raw != strconv.Itoa(requestDays) || snapshot.Get("request-log-retention.max-total-size-mb").Raw != strconv.Itoa(requestMB) ||
			snapshot.Get("logs-max-total-size-mb").Raw != strconv.Itoa(logMB) || snapshot.Get("logs-retention-days").Raw != strconv.Itoa(logDays) ||
			logs.Get("retention_days").Raw != strconv.Itoa(logDays) || logs.Get("max_total_size_mb").Raw != strconv.Itoa(logMB) ||
			logs.Get("request_retention_days").Raw != strconv.Itoa(requestDays) || logs.Get("request_max_total_size_mb").Raw != strconv.Itoa(requestMB) {
			t.Fatal("inconsistent log limits")
		}
		cfg, err := config.LoadConfig(h.settings.path)
		if err != nil || cfg.SourceETag != h.currentConfig().SourceETag || cfg.RequestLogRetention != h.currentConfig().RequestLogRetention ||
			cfg.UsageStatisticsPersistence() != enabled || cfg.UsageStatisticsMaxStorageMB != usageMB || cfg.UsageStatisticsDetailRetentionDays != usageDays ||
			cfg.LogsMaxTotalSizeMB != logMB || cfg.LogsRetentionDays != logDays {
			t.Fatalf("persisted settings differ after reload: %v", err)
		}
	}
	check(false, 1024, 0, 2048, 0, 512, 0)
	requireConfigFieldStatus(t, configFieldRequest(r, "GET", "/config/observability-defaults", ""), 404)
	requireConfigFieldStatus(t, configFieldRequest(r, "GET", "/config/request-log-retention", ""), 404)
	write("PATCH", "/config", `{"request-log-retention":{"days":3},"logs-retention-days":7}`)
	write("PATCH", "/usage/storage-config", `{"usage-statistics-detail-retention-days":30}`)
	check(false, 1024, 3, 2048, 7, 512, 30)
	write("PATCH", "/config", `{"request-log-retention":{"days":0},"logs-retention-days":0}`)
	write("PATCH", "/usage/storage-config", `{"usage-statistics-persistence-enabled":true,"usage-statistics-detail-retention-days":0}`)
	check(true, 1024, 0, 2048, 0, 512, 0)
	write("PATCH", "/config", `{"request-log-retention":{"max-total-size-mb":0},"logs-max-total-size-mb":0}`)
	write("PUT", "/usage/storage-config", `{"usage-statistics-max-storage-megabytes":0}`)
	check(true, 0, 0, 0, 0, 0, 0)
	write("DELETE", "/config/usage-statistics-persistence-enabled", "")
	write("DELETE", "/config/request-log-retention/days", "")
	check(false, 0, 0, 0, 0, 0, 0)
	write("PUT", "/config.yaml", "usage-statistics-enabled: true\n")
	check(false, 1024, 0, 2048, 0, 512, 0)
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
	if data, err := os.ReadFile(h.settings.path); err != nil || bytes.Contains(data, []byte("usage-statistics-memory-")) {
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
		data, err := os.ReadFile(h.settings.path)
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
	const source = "usage-statistics-persistence-enabled: true\nusage-statistics-memory-max-details: 42\nusage-statistics-memory-retention-days: 3\n"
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
	if data, err := os.ReadFile(h.settings.path); err != nil || string(data) != source || !h.settings.draft.UsageStatisticsPersistence() || h.settings.draft.UsageStatisticsMemoryMaxDetails != 42 || h.settings.draft.UsageStatisticsMemoryRetentionDays != 3 {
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
	if data, err := os.ReadFile(h.settings.path); err != nil || string(data) != source || rows != 22 || h.currentConfig().UsageStatisticsMemoryMaxDetails != 22 || h.settings.draft.UsageStatisticsMemoryMaxDetails != 22 {
		t.Fatal("failed apply did not restore memory limits and original YAML")
	}
}
