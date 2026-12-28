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
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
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
	UsageDetailColumnsLimit                   int    `json:"usage-detail-columns-limit,omitempty"`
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
	OAuthResultTrackingSupported              bool   `json:"oauth-result-tracking-supported"`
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
	WebRTCModesSupported                      bool   `json:"webrtc-modes-supported"`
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

	ProjectLiveWebsocketSupported bool                               `json:"project-live-websocket-supported,omitempty"`
	CodexAPILiveSessionsSupported bool                               `json:"codex-api-live-sessions-supported,omitempty"`
	ProjectMediaModels            []registry.ProjectMediaCapability  `json:"project-media-models,omitempty"`
	ProjectLiveModels             []string                           `json:"project-live-models,omitempty"`
	ProjectLiveExtensions         []string                           `json:"project-live-extensions,omitempty"`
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
	cfg, ok := h.readVersionedConfig(c)
	if !ok {
		return
	}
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
	var projectModels []registry.ProjectMediaCapability
	var liveModels, liveExtensions []string
	var realtimeModels []registry.CodexRealtimeCapability
	var columnLimit int
	role := "proxy"
	if h.sentinelOnly {
		role = "sentinel-solver"
	} else {
		projectModels = registry.ProjectMediaCapabilities()
		liveModels = []string{coreauth.OpenAILiveVoiceModel, coreauth.OpenAILiveModel}
		liveExtensions = []string{"attach", "tools", "connections", "storage"}
		realtimeModels = registry.CodexRealtimeCapabilities()
		columnLimit = config.MaxUsageDetailColumns
	}
	manager := h.routingSnapshot().manager
	imageDefaults := config.ImagesConfig{}
	c.JSON(200, &configResponse{
		ProjectMediaModels:            projectModels,
		ProjectLiveModels:             liveModels,
		ProjectLiveExtensions:         liveExtensions,
		CodexRealtimeModels:           realtimeModels,
		ProjectLiveWebsocketSupported: !h.sentinelOnly,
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
		UsageDetailColumnsLimit:         columnLimit,
		CredentialUsageCostSupported:    !h.sentinelOnly,
		UsageMemoryRetentionSupported:   true,
		MultiDocumentSupported:          true,
		ServerIDSupported:               true,
		RoutingBoardSupported:           !h.sentinelOnly && manager != nil,
		CodexReauthorizeSupported:       !h.sentinelOnly && manager != nil,
		ModelCatalogManagementSupported: true, CodexWorkModesSupported: true,
		PayloadReplaceSupported:                   true,
		CodexCompatCompactionSupported:            true,
		OAuthResultTrackingSupported:              !h.sentinelOnly,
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
		WebRTCModesSupported:                      !h.sentinelOnly,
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
