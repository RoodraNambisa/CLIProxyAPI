package management

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/systemmetrics"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type chatGPTWebUsageCacheTestExecutor struct {
	coreauth.ProviderExecutor
	snapshot helps.ChatGPTWebUsageCacheSnapshot
	updates  int
	resolved config.ResolvedChatGPTWebUsageCacheConfig
}

func (executor *chatGPTWebUsageCacheTestExecutor) Identifier() string {
	return chatgptwebauth.Provider
}

func (executor *chatGPTWebUsageCacheTestExecutor) UsageCacheSnapshot() helps.ChatGPTWebUsageCacheSnapshot {
	return executor.snapshot
}

func (executor *chatGPTWebUsageCacheTestExecutor) UpdateConfig(cfg *config.Config) {
	executor.updates++
	executor.resolved = cfg.ChatGPTWeb.UsageCache.Resolved()
}

func TestGetChatGPTWebUsageCacheReturnsDefaultsAndRuntimeStats(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	executor := &chatGPTWebUsageCacheTestExecutor{snapshot: helps.ChatGPTWebUsageCacheSnapshot{
		ActiveDiskBytes:        42,
		PeakDiskBytes:          84,
		SuccessfulCalculations: 3,
	}}
	manager.RegisterExecutor(executor)
	handler := &Handler{settings: configurationStore{draft: &config.Config{}}, authManager: manager}
	ctx, recorder := newChatGPTWebUsageCacheRequest(http.MethodGet, "")
	handler.GetChatGPTWebUsageCache(ctx)

	if recorder.Code != http.StatusOK {
		t.Fatalf("GET status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	response := decodeChatGPTWebUsageCacheResponse(t, recorder)
	if response.ImageOutputEstimator != helps.ChatGPTWebImageUsageEstimator || !response.EstimateTokenUsage || response.UsageCache.Enabled ||
		response.UsageCache.DiskThresholdMB != config.DefaultChatGPTWebUsageCacheThresholdMB ||
		response.UsageCache.MaxDiskSizeMB != config.DefaultChatGPTWebUsageCacheMaxDiskSizeMB ||
		!response.UsageCache.ResourceGuardEnabled ||
		response.UsageCache.MinAvailableDiskMB != config.DefaultChatGPTWebUsageCacheMinAvailableMB ||
		response.UsageCache.MaxFilesystemUsedPercent != config.DefaultChatGPTWebUsageCacheMaxUsedPercent ||
		response.UsageCache.OrphanRetentionMinutes != 0 ||
		response.ImageUsage.AutoOutputQuality != "medium" ||
		response.ImageUsage.FallbackUsage.Enabled ||
		response.ImageUsage.FallbackUsage.OutputImageTokens != config.DefaultChatGPTWebFallbackOutputImageTokens {
		t.Fatalf("GET response config = %#v", response)
	}
	if response.Stats.ActiveDiskBytes != 42 || response.Stats.PeakDiskBytes != 84 || response.Stats.SuccessfulCalculations != 3 {
		t.Fatalf("GET response stats = %#v", response.Stats)
	}
	if response.Filesystem.Status != systemmetrics.FilesystemStatusOK ||
		response.Filesystem.Path != filepath.Clean(os.TempDir()) ||
		response.Filesystem.TotalBytes == 0 {
		t.Fatalf("GET response filesystem = %#v", response.Filesystem)
	}
}

func TestPatchChatGPTWebUsageCachePersistsAndUpdatesRuntime(t *testing.T) {
	configPath := writeTestConfigFile(t)
	manager := coreauth.NewManager(nil, nil, nil)
	executor := &chatGPTWebUsageCacheTestExecutor{}
	manager.RegisterExecutor(executor)
	handler := &Handler{settings: configurationStore{draft: &config.Config{}, path: configPath}, authManager: manager}
	body := `{
		"estimate-token-usage":false,
		"usage-cache":{
			"enabled":true,
			"disk-threshold-mb":2,
			"max-disk-size-mb":16,
			"resource-guard-enabled":false,
			"min-available-disk-mb":4,
			"max-filesystem-used-percent":90,
			"orphan-retention-minutes":60,
			"path":"/tmp/web-usage"
		},
		"image-usage":{
			"auto-output-quality":"high",
			"fallback-usage":{
				"enabled":true,
				"input-text-tokens":11,
				"input-image-tokens":12,
				"output-text-tokens":13,
				"output-image-tokens":2014
			}
		}
	}`
	ctx, recorder := newChatGPTWebUsageCacheRequest(http.MethodPatch, body)
	handler.PatchChatGPTWebUsageCache(ctx)

	if recorder.Code != http.StatusOK {
		t.Fatalf("PATCH status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if executor.updates != 1 ||
		!executor.resolved.Enabled ||
		executor.resolved.DiskThresholdMB != 2 ||
		executor.resolved.ResourceGuardEnabled ||
		executor.resolved.MinAvailableDiskMB != 4 ||
		executor.resolved.MaxFilesystemUsedPercent != 90 ||
		executor.resolved.OrphanRetentionMinutes != 60 {
		t.Fatalf("runtime update = count %d, config %#v", executor.updates, executor.resolved)
	}
	reloaded, errLoad := config.LoadConfig(configPath)
	if errLoad != nil {
		t.Fatalf("LoadConfig() error = %v", errLoad)
	}
	if reloaded.ChatGPTWeb.TokenUsageEstimationEnabled() || !reloaded.ChatGPTWeb.UsageCache.Resolved().Enabled ||
		reloaded.ChatGPTWeb.UsageCache.Resolved().OrphanRetentionMinutes != 60 ||
		reloaded.ChatGPTWeb.ImageUsage.ResolvedAutoOutputQuality() != "high" {
		t.Fatalf("persisted config = %#v", reloaded.ChatGPTWeb)
	}
	fallback := reloaded.ChatGPTWeb.ImageUsage.FallbackUsage.Resolved()
	if !fallback.Enabled || fallback.InputTextTokens != 11 || fallback.InputImageTokens != 12 ||
		fallback.OutputTextTokens != 13 || fallback.OutputImageTokens != 2014 {
		t.Fatalf("persisted fallback = %#v", fallback)
	}
}

func TestPatchChatGPTWebImageFallbackUsageIsPartialAndStrict(t *testing.T) {
	handler := &Handler{settings: configurationStore{draft: &config.Config{}, path: writeTestConfigFile(t)}}
	ctx, recorder := newChatGPTWebUsageCacheRequest(http.MethodPatch, `{
		"image-usage":{"fallback-usage":{"enabled":true,"output-image-tokens":2500}}
	}`)
	handler.PatchChatGPTWebUsageCache(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("PATCH status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	fallback := handler.settings.draft.ChatGPTWeb.ImageUsage.FallbackUsage.Resolved()
	if !fallback.Enabled || fallback.OutputImageTokens != 2500 ||
		fallback.InputTextTokens != 0 || fallback.InputImageTokens != 0 || fallback.OutputTextTokens != 0 {
		t.Fatalf("fallback = %#v", fallback)
	}

	ctx, recorder = newChatGPTWebUsageCacheRequest(http.MethodPatch, `{
		"image-usage":{"fallback-usage":{"unknown":1}}
	}`)
	handler.PatchChatGPTWebUsageCache(ctx)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("strict PATCH status = %d, want 400: %s", recorder.Code, recorder.Body.String())
	}
	if got := handler.settings.draft.ChatGPTWeb.ImageUsage.FallbackUsage.Resolved(); got != fallback {
		t.Fatalf("fallback mutated after rejection: %#v", got)
	}
}

func TestChatGPTWebUsageCacheRejectsInvalidThresholdWithoutMutation(t *testing.T) {
	threshold := int64(2)
	maximum := int64(16)
	enabled := true
	handler := &Handler{settings: configurationStore{draft: &config.Config{ChatGPTWeb: config.ChatGPTWebConfig{
		UsageCache: config.ChatGPTWebUsageCacheConfig{
			Enabled: &enabled, DiskThresholdMB: &threshold, MaxDiskSizeMB: &maximum,
		},
	}}}}
	ctx, recorder := newChatGPTWebUsageCacheRequest(http.MethodPatch, `{"usage-cache":{"disk-threshold-mb":32}}`)
	handler.PatchChatGPTWebUsageCache(ctx)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("PATCH status = %d, want 400: %s", recorder.Code, recorder.Body.String())
	}
	if got := handler.settings.draft.ChatGPTWeb.UsageCache.Resolved(); got.DiskThresholdMB != 2 || got.MaxDiskSizeMB != 16 {
		t.Fatalf("config mutated after rejection: %#v", got)
	}
}

func TestPutChatGPTWebUsageCacheRequiresCompleteBody(t *testing.T) {
	handler := &Handler{settings: configurationStore{draft: &config.Config{}}}
	ctx, recorder := newChatGPTWebUsageCacheRequest(http.MethodPut, `{"estimate-token-usage":true}`)
	handler.PutChatGPTWebUsageCache(ctx)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("PUT status = %d, want 400: %s", recorder.Code, recorder.Body.String())
	}
}

func TestPutChatGPTWebUsageCacheOldSchemaPreservesOrphanRetention(t *testing.T) {
	configPath := writeTestConfigFile(t)
	retention := 60
	handler := &Handler{
		settings: configurationStore{draft: &config.Config{ChatGPTWeb: config.ChatGPTWebConfig{
			UsageCache: config.ChatGPTWebUsageCacheConfig{
				OrphanRetentionMinutes: &retention,
			},
		}}, path: configPath},
	}
	body := `{
		"estimate-token-usage":true,
		"usage-cache":{
			"enabled":true,
			"disk-threshold-mb":2,
			"max-disk-size-mb":16,
			"path":"/tmp/web-usage"
		},
		"image-usage":{"auto-output-quality":"medium"}
	}`
	ctx, recorder := newChatGPTWebUsageCacheRequest(http.MethodPut, body)
	handler.PutChatGPTWebUsageCache(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200: %s", recorder.Code, recorder.Body.String())
	}
	if got := handler.settings.draft.ChatGPTWeb.UsageCache.Resolved().OrphanRetentionMinutes; got != retention {
		t.Fatalf("orphan retention = %d, want %d", got, retention)
	}
}

func newChatGPTWebUsageCacheRequest(method, body string) (*gin.Context, *httptest.ResponseRecorder) {
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(method, "/v0/management/chatgpt-web/usage-cache", strings.NewReader(body))
	ctx.Request.Header.Set("Content-Type", "application/json")
	return ctx, recorder
}

func decodeChatGPTWebUsageCacheResponse(t *testing.T, recorder *httptest.ResponseRecorder) chatGPTWebUsageCacheResponse {
	t.Helper()
	var response chatGPTWebUsageCacheResponse
	if errDecode := json.Unmarshal(recorder.Body.Bytes(), &response); errDecode != nil {
		t.Fatalf("json.Unmarshal() error = %v; body=%s", errDecode, recorder.Body.String())
	}
	return response
}
