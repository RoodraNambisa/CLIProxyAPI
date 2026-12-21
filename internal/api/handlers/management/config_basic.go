package management

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/googleultra"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	log "github.com/sirupsen/logrus"
)

const (
	latestReleaseURL       = "https://api.github.com/repos/router-for-me/CLIProxyAPI/releases/latest"
	latestReleaseUserAgent = "CLIProxyAPI"
)

type safeRemoteManagementConfig struct {
	RequestCapture config.RequestCapturePolicy        `json:"request-capture"`
	LiveLogs       config.LiveLogsConfig              `json:"live-logs"`
	Diagnostics    config.ManagementDiagnosticsConfig `json:"diagnostics"`
}

// Keep editor presets separate from the configured allowlists. In particular,
// saving an unrelated option must never pin today's defaults in YAML.
type codexImageModelDefaults struct {
	Default string   `json:"default"`
	Tools   []string `json:"tools"`
	Native  []string `json:"native"`
}

type configResponse struct {
	LogManagementV2Supported                  bool   `json:"log-management-v2-supported"`
	CommercialModeActive                      bool   `json:"commercial-mode-active"`
	RequestCaptureSupported                   bool   `json:"request-capture-supported"`
	RequestErrorLog                           bool   `json:"request-error-log"`
	AvailableModelsSupported                  bool   `json:"available-models-supported"`
	ConfigFieldsSupported                     bool   `json:"config-fields-supported"`
	UsageDetailColumnsSupported               bool   `json:"usage-detail-columns-supported"`
	CredentialUsageCostSupported              bool   `json:"credential-usage-cost-supported"`
	UsageMemoryRetentionSupported             bool   `json:"usage-memory-retention-supported"`
	MultiDocumentSupported                    bool   `json:"yaml-multi-document-supported"`
	ServerIDSupported                         bool   `json:"server-id-supported"`
	RoutingBoardSupported                     bool   `json:"routing-board-supported"`
	CodexReauthorizeSupported                 bool   `json:"codex-reauthorize-supported"`
	ModelCatalogManagementSupported           bool   `json:"model-catalog-management-supported"`
	CodexWorkModesSupported                   bool   `json:"codex-work-modes-supported"`
	PayloadReplaceSupported                   bool   `json:"payload-replace-supported"`
	CodexCompatCompactionSupported            bool   `json:"codex-compat-compaction-supported"`
	OAuthLoginProxySupported                  bool   `json:"oauth-login-proxy-supported"`
	CredentialRecoverySupported               bool   `json:"credential-recovery-supported"`
	CooldownPolicySupported                   bool   `json:"cooldown-policy-supported"`
	SessionAffinityRebindSupported            bool   `json:"session-affinity-rebind-supported"`
	OAuthSettingsSupported                    bool   `json:"oauth-settings-supported"`
	CredentialModelAliasesSupported           bool   `json:"oauth-credential-model-aliases-supported"`
	OpenAIVideosSupported                     bool   `json:"openai-videos-supported"`
	VertexStreamingSupported                  bool   `json:"vertex-stream-function-call-arguments-supported"`
	NanoBananaSupported                       bool   `json:"gemini-nano-banana-3-supported"`
	GoogleUltraSupported                      bool   `json:"google-ultra-supported"`
	GoogleUltraConfigured                     bool   `json:"google-ultra-configured"`
	MediaSettingsSupported                    bool   `json:"media-settings-supported"`
	NetworkSettingsSupported                  bool   `json:"network-settings-supported"`
	ClientIPCheckSupported                    bool   `json:"client-ip-check-supported"`
	APIManagementSupported                    bool   `json:"api-credential-management-supported"`
	AuthModelExclusionsImagePrioritySupported bool   `json:"auth-model-exclusions-image-priority-supported"`
	FillOrderSupported                        bool   `json:"fill-order-supported"`
	SessionAffinityCapacitySpilloverSupported bool   `json:"session-affinity-capacity-spillover-supported"`
	ServiceTierPolicySupported                bool   `json:"service-tier-policy-supported"`
	ServiceTierPreviewSupported               bool   `json:"service-tier-preview-supported"`
	CodexCredentialImageGenerationSupported   bool   `json:"codex-credential-image-generation-supported"`
	CodexIdentityPolicySupported              bool   `json:"codex-identity-policy-supported"`
	AdmissionSupported                        bool   `json:"admission-supported"`
	TrafficSupported                          bool   `json:"traffic-supported"`
	RuntimeRole                               string `json:"runtime-role"`

	CodexAPILiveSessionsSupported bool                               `json:"codex-api-live-sessions-supported,omitempty"`
	CodexRealtimeModels           []registry.CodexRealtimeCapability `json:"codex-realtime-models,omitempty"`
	CodexImageModelDefaults       codexImageModelDefaults            `json:"codex-image-model-defaults"`
	ObservabilityDefaults         config.ObservabilitySettings       `json:"observability-defaults"`
	*config.Config
	RemoteManagement safeRemoteManagementConfig `json:"remote-management"`
}

func (h *Handler) GetConfig(c *gin.Context) {
	if h == nil {
		c.JSON(200, gin.H{})
		return
	}
	// Read the published snapshot and version in the same transaction.
	unlock, ok := h.settings.lockConfigRead(c)
	if !ok {
		return
	}
	cfg := h.currentConfig()
	if cfg != nil && h.settings.path != "" {
		setConfigETag(c, cfg.SourceETag)
	}
	unlock()
	if cfg == nil {
		c.JSON(200, gin.H{})
		return
	}
	snapshot, errSnapshot := cloneConfigWithMaskedProxyURLs(cfg)
	if errSnapshot != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to snapshot configuration"})
		return
	}
	snapshot.UsageStatisticsMemoryMaxDetails, snapshot.UsageStatisticsMemoryRetentionDays = cfg.UsageMemoryLimits()
	snapshot.UsageStatisticsPersistenceEnabled = new(cfg.UsageStatisticsPersistence())
	var realtimeModels []registry.CodexRealtimeCapability
	role := "proxy"
	if h.sentinelOnly {
		role = "sentinel-solver"
	} else {
		realtimeModels = registry.CodexRealtimeCapabilities()
	}
	manager := h.routingSnapshot().manager
	imageDefaults := config.ImagesConfig{}
	c.JSON(200, &configResponse{
		CodexRealtimeModels:           realtimeModels,
		CodexAPILiveSessionsSupported: !h.sentinelOnly,
		CodexImageModelDefaults: codexImageModelDefaults{
			Default: imageDefaults.ResolvedImageModel(),
			Tools:   imageDefaults.ResolvedImageModels(),
			Native:  config.DefaultCodexImageModels(),
		},
		LogManagementV2Supported:        !h.sentinelOnly,
		CommercialModeActive:            h.activeCommercialMode(),
		RequestCaptureSupported:         !h.sentinelOnly,
		ObservabilityDefaults:           config.DefaultObservability(),
		RequestErrorLog:                 cfg.RequestErrorLogEnabled(),
		AvailableModelsSupported:        !h.sentinelOnly,
		ConfigFieldsSupported:           true,
		UsageDetailColumnsSupported:     !h.sentinelOnly,
		CredentialUsageCostSupported:    !h.sentinelOnly,
		UsageMemoryRetentionSupported:   true,
		MultiDocumentSupported:          true,
		ServerIDSupported:               true,
		RoutingBoardSupported:           !h.sentinelOnly && manager != nil,
		CodexReauthorizeSupported:       !h.sentinelOnly && manager != nil,
		ModelCatalogManagementSupported: true, CodexWorkModesSupported: true,
		PayloadReplaceSupported:                   true,
		CodexCompatCompactionSupported:            true,
		OAuthLoginProxySupported:                  true,
		CredentialRecoverySupported:               true,
		CooldownPolicySupported:                   true,
		SessionAffinityRebindSupported:            true,
		OAuthSettingsSupported:                    true,
		CredentialModelAliasesSupported:           true,
		OpenAIVideosSupported:                     !h.sentinelOnly,
		VertexStreamingSupported:                  !h.sentinelOnly,
		NanoBananaSupported:                       !h.sentinelOnly,
		GoogleUltraSupported:                      !h.sentinelOnly,
		GoogleUltraConfigured:                     !h.sentinelOnly && googleultra.IsConfigured(cfg),
		MediaSettingsSupported:                    !h.sentinelOnly,
		NetworkSettingsSupported:                  !h.sentinelOnly,
		ClientIPCheckSupported:                    !h.sentinelOnly,
		APIManagementSupported:                    true,
		AuthModelExclusionsImagePrioritySupported: true,
		RuntimeRole:                               role, FillOrderSupported: manager != nil && manager.FillOrderSupported(), SessionAffinityCapacitySpilloverSupported: true, AdmissionSupported: true, TrafficSupported: true, CodexIdentityPolicySupported: true, CodexCredentialImageGenerationSupported: true,
		ServiceTierPolicySupported:  true,
		ServiceTierPreviewSupported: !h.sentinelOnly,
		Config:                      &snapshot,
		RemoteManagement: safeRemoteManagementConfig{
			LiveLogs:       cfg.RemoteManagement.LiveLogs,
			RequestCapture: cfg.RemoteManagement.RequestCapture.Resolved(),
			Diagnostics: config.ManagementDiagnosticsConfig{
				DetailLevel: cfg.RemoteManagement.Diagnostics.ResolvedDetailLevel(),
			},
		},
	})
}

type releaseInfo struct {
	TagName string `json:"tag_name"`
	Name    string `json:"name"`
}

// GetLatestVersion returns the latest release version from GitHub without downloading assets.
func (h *Handler) GetLatestVersion(c *gin.Context) {
	client := &http.Client{Timeout: 10 * time.Second}
	proxyURL := ""
	if cfg := h.currentConfig(); cfg != nil {
		proxyURL = strings.TrimSpace(cfg.ProxyURL)
	}
	if proxyURL != "" {
		sdkCfg := &sdkconfig.SDKConfig{ProxyURL: proxyURL}
		util.SetProxy(sdkCfg, client)
	}

	req, err := http.NewRequestWithContext(c.Request.Context(), http.MethodGet, latestReleaseURL, nil)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "request_create_failed", "message": err.Error()})
		return
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", latestReleaseUserAgent)

	resp, err := client.Do(req)
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": "request_failed", "message": err.Error()})
		return
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.WithError(errClose).Debug("failed to close latest version response body")
		}
	}()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		c.JSON(http.StatusBadGateway, gin.H{"error": "unexpected_status", "message": fmt.Sprintf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))})
		return
	}

	var info releaseInfo
	if errDecode := json.NewDecoder(resp.Body).Decode(&info); errDecode != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": "decode_failed", "message": errDecode.Error()})
		return
	}

	version := strings.TrimSpace(info.TagName)
	if version == "" {
		version = strings.TrimSpace(info.Name)
	}
	if version == "" {
		c.JSON(http.StatusBadGateway, gin.H{"error": "invalid_response", "message": "missing release version"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"latest-version": version})
}

// WriteConfig accepts a complete YAML stream. The supplied document bytes,
// including block scalar indentation and later documents, are significant.
func WriteConfig(path string, data []byte) error {
	if _, err := config.DecodeFirstConfigDocument(data); err != nil {
		return err
	}
	return writeConfigBytes(path, data)
}

func writeConfigBytes(path string, data []byte) error {
	before, err := config.ReadConfigFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return config.WriteConfigFileFromSnapshot(path, before, data)
}

func (h *Handler) PutConfigYAML(c *gin.Context) {
	unlock, ok := h.beginConfigWrite(c)
	if !ok {
		return
	}
	defer unlock()
	body, ok := readConfigBody(c)
	if !ok {
		return
	}
	previous, ok := h.settings.configWriteSource(c, true)
	if !ok {
		return
	}
	h.commitConfigDocument(c, previous, body, true)
}

func (store *configurationStore) rollbackConfigYAMLLocked(previousBody []byte, previousExisted bool, previousCfg *config.Config) error {
	err := store.restorePersistedConfigFileLocked(previousBody, previousExisted)
	store.draft = previousCfg
	return err
}

// GetConfigYAML returns the raw config.yaml file bytes without re-encoding.
// It preserves comments and original formatting/styles.
func (h *Handler) GetConfigYAML(c *gin.Context) {
	unlock, ok := h.settings.lockConfigRead(c)
	if !ok {
		return
	}
	data, err := config.ReadConfigFile(h.settings.path)
	unlock()
	if err != nil {
		if os.IsNotExist(err) {
			configFailure(c, http.StatusNotFound, "not_found", "Configuration file not found.")
			return
		}
		configReadFailure(c, err)
		return
	}
	setConfigETag(c, configETag(data))
	charset := "utf-8"
	if len(data) >= 2 && (string(data[:2]) == "\xff\xfe" || string(data[:2]) == "\xfe\xff") {
		charset = "utf-16"
	}
	c.Header("Content-Type", "application/yaml; charset="+charset)
	c.Header("Cache-Control", "no-store")
	c.Header("X-Content-Type-Options", "nosniff")
	// Write raw bytes as-is
	_, _ = c.Writer.Write(data)
}

// Debug
func (h *Handler) GetDebug(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"debug": cfg != nil && cfg.Debug})
}
func (h *Handler) PutDebug(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.Debug = v })
}

// UsageStatisticsEnabled
func (h *Handler) GetUsageStatisticsEnabled(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"usage-statistics-enabled": cfg != nil && cfg.UsageStatisticsEnabled})
}
func (h *Handler) PutUsageStatisticsEnabled(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.UsageStatisticsEnabled = v })
}

// UsageStatisticsEnabled
func (h *Handler) GetLoggingToFile(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"logging-to-file": cfg != nil && cfg.LoggingToFile})
}
func (h *Handler) PutLoggingToFile(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.LoggingToFile = v })
}

// LogsMaxTotalSizeMB
func (h *Handler) GetLogsMaxTotalSizeMB(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"logs-max-total-size-mb": cfg.LogsMaxTotalSizeMB})
}
func (h *Handler) PutLogsMaxTotalSizeMB(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	value := *body.Value
	if value < 0 {
		value = 0
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	h.settings.draft.LogsMaxTotalSizeMB = value
	h.persistLocked(c)
}

// LogsRetentionDays
func (h *Handler) GetLogsRetentionDays(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"logs-retention-days": cfg.LogsRetentionDays})
}

func (h *Handler) PutLogsRetentionDays(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil || *body.Value < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	h.settings.draft.LogsRetentionDays = *body.Value
	h.persistLocked(c)
}

// ErrorLogsMaxFiles
func (h *Handler) GetErrorLogsMaxFiles(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"error-logs-max-files": cfg.ErrorLogsMaxFiles})
}
func (h *Handler) PutErrorLogsMaxFiles(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	value := *body.Value
	if value < 0 {
		value = 10
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	h.settings.draft.ErrorLogsMaxFiles = value
	h.persistLocked(c)
}

// Request log
func (h *Handler) GetRequestLog(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"request-log": cfg != nil && cfg.RequestLog})
}
func (h *Handler) PutRequestLog(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.RequestLog = v })
}

// Request body audit
func (h *Handler) GetRequestBodyAudit(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"request-body-audit": config.NormalizeRequestBodyAudit(cfg.RequestBodyAudit)})
}

func (h *Handler) PutRequestBodyAudit(c *gin.Context) {
	if h == nil || h.currentConfig() == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	var body struct {
		Value *config.RequestBodyAuditConfig `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	h.settings.draft.RequestBodyAudit = config.NormalizeRequestBodyAudit(*body.Value)
	h.persistLocked(c)
}

func (h *Handler) GetRequestBodyRelease(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"request-body-release": config.NormalizeRequestBodyRelease(cfg.RequestBodyRelease)})
}

func (h *Handler) PutRequestBodyRelease(c *gin.Context) {
	if h == nil || h.currentConfig() == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	var body struct {
		Value *config.RequestBodyReleaseConfig `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	h.settings.draft.RequestBodyRelease = config.NormalizeRequestBodyRelease(*body.Value)
	h.persistLocked(c)
}

// Websocket auth
func (h *Handler) GetWebsocketAuth(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"ws-auth": cfg != nil && cfg.WebsocketAuth})
}
func (h *Handler) PutWebsocketAuth(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.WebsocketAuth = v })
}

// Request retry
func (h *Handler) GetRequestRetry(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"request-retry": cfg.RequestRetry})
}
func (h *Handler) PutRequestRetry(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v int) { draft.RequestRetry = clampNonNegativeInt(v) })
}

func (h *Handler) GetNonRetryableErrors(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"non-retryable-errors": config.NormalizeNonRetryableErrorRules(cfg.NonRetryableErrors)})
}

func (h *Handler) PutNonRetryableErrors(c *gin.Context) {
	if h == nil || h.currentConfig() == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	var body struct {
		Value *[]config.NonRetryableErrorRule `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	h.settings.draft.NonRetryableErrors = config.NormalizeNonRetryableErrorRules(*body.Value)
	h.persistLocked(c)
}

func (h *Handler) GetAuthModelExclusions(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"auth-model-exclusions":                          config.NormalizeAuthModelExclusionRules(cfg.AuthModelExclusions),
		"auth-model-exclusions-image-priority-supported": true,
	})
}

func (h *Handler) PutAuthModelExclusions(c *gin.Context) {
	if h == nil || h.currentConfig() == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	var body struct {
		Value *[]config.AuthModelExclusionRule `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	h.settings.draft.AuthModelExclusions = config.NormalizeAuthModelExclusionRules(*body.Value)
	h.persistLocked(c)
}

// Max retry credentials
func (h *Handler) GetMaxRetryCredentials(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"max-retry-credentials": cfg.MaxRetryCredentials})
}
func (h *Handler) PutMaxRetryCredentials(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v int) { draft.MaxRetryCredentials = clampNonNegativeInt(v) })
}

// Max retry interval
func (h *Handler) GetMaxRetryInterval(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"max-retry-interval": cfg.MaxRetryInterval})
}
func (h *Handler) PutMaxRetryInterval(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v int) { draft.MaxRetryInterval = clampNonNegativeInt(v) })
}

// ForceModelPrefix
func (h *Handler) GetForceModelPrefix(c *gin.Context) {
	cfg := h.currentConfig()
	c.JSON(200, gin.H{"force-model-prefix": cfg != nil && cfg.ForceModelPrefix})
}
func (h *Handler) PutForceModelPrefix(c *gin.Context) {
	writeScalar(h, c, func(draft *config.Config, v bool) { draft.ForceModelPrefix = v })
}

func normalizeRoutingStrategy(strategy string) (string, bool) {
	return config.NormalizeRoutingStrategy(strategy)
}

func clampNonNegativeInt(value int) int {
	if value < 0 {
		return 0
	}
	return value
}

func normalizeFillFirstRange(value int) int {
	return config.NormalizeFillFirstRange(value)
}

func normalizeFillFirstPerAuthRPM(value int) int {
	return config.NormalizeFillFirstPerAuthRPM(value)
}

func normalizePerAuthRequestLimit(value int) int {
	return config.NormalizePerAuthRequestLimit(value)
}

func normalizePerAuthRequestWindowMinutes(value int) int {
	return config.NormalizePerAuthRequestWindowMinutes(value)
}

func (h *Handler) updateRoutingConfig(c *gin.Context, update func(*config.RoutingConfig)) bool {
	if h == nil || h.currentConfig() == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "config not initialized"})
		return false
	}
	h.settings.mu.Lock()
	defer h.settings.mu.Unlock()
	routing := h.settings.draft.Routing
	update(&routing)
	normalized, errNormalize := config.NormalizeRoutingConfig(routing)
	if errNormalize != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid routing config", "message": errNormalize.Error()})
		return false
	}
	h.settings.draft.Routing = normalized
	return h.persistLocked(c)
}

// RoutingStrategy
func (h *Handler) GetRoutingStrategy(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	strategy, ok := normalizeRoutingStrategy(cfg.Routing.Strategy)
	if !ok {
		c.JSON(200, gin.H{"strategy": strings.TrimSpace(cfg.Routing.Strategy)})
		return
	}
	c.JSON(200, gin.H{"strategy": strategy})
}
func (h *Handler) PutRoutingStrategy(c *gin.Context) {
	var body struct {
		Value *string `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	normalized, ok := normalizeRoutingStrategy(*body.Value)
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid strategy"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.Strategy = normalized
	}) {
		return
	}
}

func (h *Handler) GetRoutingFillFirstRange(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"fill-first-range": normalizeFillFirstRange(cfg.Routing.FillFirstRange)})
}

func (h *Handler) PutRoutingFillFirstRange(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.FillFirstRange = normalizeFillFirstRange(*body.Value)
	}) {
		return
	}
}

func (h *Handler) GetRoutingFillFirstPerAuthRPM(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"fill-first-per-auth-rpm": normalizeFillFirstPerAuthRPM(cfg.Routing.FillFirstPerAuthRPM)})
}

func (h *Handler) PutRoutingFillFirstPerAuthRPM(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.FillFirstPerAuthRPM = normalizeFillFirstPerAuthRPM(*body.Value)
	}) {
		return
	}
}

func (h *Handler) GetRoutingPerAuthRequestLimit(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"per-auth-request-limit": normalizePerAuthRequestLimit(cfg.Routing.PerAuthRequestLimit)})
}

func (h *Handler) PutRoutingPerAuthRequestLimit(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.PerAuthRequestLimit = normalizePerAuthRequestLimit(*body.Value)
	}) {
		return
	}
}

func (h *Handler) GetRoutingPerAuthRequestWindowMinutes(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"per-auth-request-window-minutes": normalizePerAuthRequestWindowMinutes(cfg.Routing.PerAuthRequestWindowMinutes)})
}

func (h *Handler) PutRoutingPerAuthRequestWindowMinutes(c *gin.Context) {
	var body struct {
		Value *int `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.PerAuthRequestWindowMinutes = normalizePerAuthRequestWindowMinutes(*body.Value)
	}) {
		return
	}
}

func (h *Handler) GetRoutingPriorityOverrides(c *gin.Context) {
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	c.JSON(200, gin.H{"priority-overrides": cfg.Routing.PriorityOverrides, "features": gin.H{"credential_request_limits": true, "codex_identity_policy": true, "session_affinity_capacity_spillover": true, "service_tier_policy": true}})
}

func (h *Handler) PutRoutingPriorityOverrides(c *gin.Context) {
	var body struct {
		Value *[]config.RoutingPriorityOverride `json:"value"`
	}
	if errBindJSON := c.ShouldBindJSON(&body); errBindJSON != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	if !h.updateRoutingConfig(c, func(routing *config.RoutingConfig) {
		routing.PriorityOverrides = *body.Value
	}) {
		return
	}
}

// Proxy URL
func (h *Handler) GetProxyURL(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	cfg := h.currentConfig()
	if cfg == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "configuration unavailable"})
		return
	}
	proxyURL := proxyutil.MaskProxyURL(cfg.ProxyURL)
	c.JSON(200, gin.H{"proxy-url": proxyURL})
}
func (h *Handler) PutProxyURL(c *gin.Context) {
	var body struct {
		Value *string `json:"value"`
	}
	if errBind := c.ShouldBindJSON(&body); errBind != nil || body.Value == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid body"})
		return
	}
	h.settings.mu.Lock()
	previous := h.settings.draft.ProxyURL
	value := strings.TrimSpace(*body.Value)
	if isMaskedProxyURL(value) && !replaceMaskedProxyRequested(c) {
		if !proxyutil.MaskedProxyURLMatches(value, previous) {
			h.settings.mu.Unlock()
			c.JSON(http.StatusBadRequest, gin.H{"error": "value must contain the complete proxy credential"})
			return
		}
		value = previous
	}
	h.settings.draft.ProxyURL = value
	if !h.persistLocked(c) {
		h.settings.draft.ProxyURL = previous
	}
	h.settings.mu.Unlock()
}
func (h *Handler) DeleteProxyURL(c *gin.Context) {
	h.settings.mu.Lock()
	previous := h.settings.draft.ProxyURL
	h.settings.draft.ProxyURL = ""
	if !h.persistLocked(c) {
		h.settings.draft.ProxyURL = previous
	}
	h.settings.mu.Unlock()
}
