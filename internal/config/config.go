// Package config provides configuration management for the CLI Proxy API server.
// It handles loading and parsing YAML configuration files, and provides structured
// access to application settings including server port, authentication directory,
// debug settings, proxy configuration, and API keys.
package config

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
	"gopkg.in/yaml.v3"
)

const (
	DefaultPanelGitHubRepository        = "https://github.com/RoodraNambisa/Cli-Proxy-API-Management-Center"
	DefaultPprofAddr                    = "127.0.0.1:8316"
	DefaultCodexFingerprintMode         = "device"
	DefaultCodexSessionIdentityPoolSize = 1
	MaxCodexSessionIdentityPoolSize     = 64

	DefaultRequestBodyAuditStatusCode = http.StatusBadRequest
	DefaultRequestBodyAuditMessage    = "Request body was rejected by policy."
	DefaultRequestBodyAuditType       = "invalid_request_error"
	DefaultRequestBodyAuditCode       = "request_body_blocked"

	DisabledImageGenerationToolActionRemove = "remove"
	DisabledImageGenerationToolActionError  = "error"

	DefaultDisabledImageGenerationToolStatusCode = http.StatusBadRequest
	DefaultDisabledImageGenerationToolMessage    = "image_generation tool is disabled for this credential"
	DefaultDisabledImageGenerationToolType       = "image_generation_disabled"
	DefaultDisabledImageGenerationToolCode       = "image_generation_disabled"

	DefaultChatGPTWebSentinelSDKQueueSize      = 32
	DefaultChatGPTWebSentinelSDKCacheVersions  = 3
	RecommendedChatGPTWebSentinelSDKWorkers    = 16
	MaxChatGPTWebSentinelSDKQueueSize          = 1024
	MaxChatGPTWebSentinelSDKCacheVersions      = 5
	DefaultChatGPTWebUsageCacheThresholdMB     = 1
	DefaultChatGPTWebUsageCacheMaxDiskSizeMB   = 1024
	DefaultChatGPTWebUsageCacheMinAvailableMB  = 1024
	DefaultChatGPTWebUsageCacheMaxUsedPercent  = 95
	MaxChatGPTWebUsageCacheOrphanRetention     = 10080
	MaxChatGPTWebUsageCacheMegabytes           = (1<<63 - 1) >> 20
	DefaultChatGPTWebAutoOutputQuality         = "medium"
	DefaultChatGPTWebFallbackOutputImageTokens = 2000
	DefaultChatGPTWebImageUpstreamModel        = "auto"
	DefaultChatGPTWebAutoReloginMaxRetries     = 3
	DefaultChatGPTWebAutoReloginJitterPercent  = 20
	DefaultChatGPTWebAutoReloginWorkers        = 4
	DefaultChatGPTWebAutoReloginQueueSize      = 4096
	DefaultChatGPTWebManualReloginConcurrency  = 4
	MaxChatGPTWebAutoReloginRetries            = 10
	MaxChatGPTWebAutoReloginJitterPercent      = 100
	MaxChatGPTWebAutoReloginWorkers            = 256
	MaxChatGPTWebAutoReloginQueueSize          = 1_000_000
	MinChatGPTWebManualReloginConcurrency      = 1
	// Deprecated: this advisory alias is not a validation limit. Use RecommendedMaxChatGPTWebManualReloginConcurrency.
	MaxChatGPTWebManualReloginConcurrency      = RecommendedMaxChatGPTWebManualReloginConcurrency
	DefaultChatGPTWebImportWorkers             = 4
	MaxChatGPTWebImportWorkers                 = 32
	DefaultChatGPTWebTimezone                  = "UTC"
	DefaultChatGPTWebTimezoneOffsetMinutes     = 0
	MinChatGPTWebTimezoneOffsetMinutes         = -840
	MaxChatGPTWebTimezoneOffsetMinutes         = 840
	DefaultChatGPTWebAccountInfoWorkers        = 4
	DefaultChatGPTWebAccountInfoQueueSize      = 256
	DefaultChatGPTWebAccountInfoTTLMinutes     = 15
	DefaultChatGPTWebAccountInfoPeriodMinutes  = 0
	DefaultChatGPTWebAccountInfoJitterSeconds  = 30
	DefaultChatGPTWebAccountInfoMaxRetries     = 3
	MaxChatGPTWebAccountInfoWorkers            = 32
	MaxChatGPTWebAccountInfoQueueSize          = 10000
	MaxChatGPTWebAccountInfoTTLMinutes         = 1440
	MaxChatGPTWebAccountInfoPeriodMinutes      = 10080
	MaxChatGPTWebAccountInfoJitterSeconds      = 300
	MaxChatGPTWebAccountInfoRetries            = 10
	DefaultChatGPTWebLoginProxyRequestAttempts = 3
	DefaultChatGPTWebLoginProxyFlowAttempts    = 2
	DefaultChatGPTWebLoginProxyRetryDelayMS    = 800
	DefaultChatGPTWebLoginProxyTimeoutSeconds  = 90
	MinChatGPTWebLoginProxyRequestAttempts     = 1
	MaxChatGPTWebLoginProxyRequestAttempts     = 10
	MinChatGPTWebLoginProxyFlowAttempts        = 1
	MaxChatGPTWebLoginProxyFlowAttempts        = 5
	MinChatGPTWebLoginProxyRetryDelayMS        = 0
	MaxChatGPTWebLoginProxyRetryDelayMS        = 10000
	MinChatGPTWebLoginProxyTimeoutSeconds      = 30
	MaxChatGPTWebLoginProxyTimeoutSeconds      = 600
)

const RecommendedMaxChatGPTWebManualReloginConcurrency = 512

// GoogleUltraConfig holds a user-provided loopback OAuth client.
type GoogleUltraConfig struct {
	ClientID      string `yaml:"client-id" json:"client-id"`
	ClientSecret  string `yaml:"client-secret" json:"-"`
	ClientVersion string `yaml:"client-version" json:"client-version"`
}

// Config represents the application's configuration, loaded from a YAML file.
type Config struct {
	// Models overrides the ordinary and Codex client catalog sources independently.
	Models             registry.CatalogSources `yaml:"models,omitempty" json:"models,omitempty"`
	GoogleUltra        GoogleUltraConfig       `yaml:"google-ultra,omitempty" json:"google-ultra"`
	apiCredentialIndex map[string]APICredentialRef
	// ManagementUI stores shared control-panel display preferences.
	ManagementUI ManagementUIConfig `yaml:"management-ui,omitempty" json:"management-ui"`
	ProxyIP      *ProxyIPConfig     `yaml:"proxy-ip,omitempty" json:"proxy-ip,omitempty"`
	SDKConfig    `yaml:",inline"`
	// Host is the network host/interface on which the API server will bind.
	// Default is empty ("") to bind all interfaces (IPv4 + IPv6). Use "127.0.0.1" or "localhost" for local-only access.
	Host string `yaml:"host" json:"-"`
	// Port is the network port on which the API server will listen.
	Port int `yaml:"port" json:"-"`

	ResponseCompression        ResponseCompressionConfig `yaml:"response-compression" json:"response-compression"`
	MaxRequestBodyBytes        int64                     `yaml:"max-request-body-bytes" json:"max-request-body-bytes"`
	TrustedProxies             TrustedProxyList          `yaml:"trusted-proxies,omitempty" json:"trusted-proxies"`
	ShutdownTimeoutSeconds     int                       `yaml:"shutdown-timeout" json:"shutdown-timeout"`
	TLSHandshakeTimeoutSeconds int                       `yaml:"tls-handshake-timeout-seconds" json:"tls-handshake-timeout-seconds"`

	// TLS config controls HTTPS server settings.
	TLS TLSConfig `yaml:"tls" json:"tls"`

	// RemoteManagement nests management-related options under 'remote-management'.
	RemoteManagement RemoteManagement `yaml:"remote-management" json:"-"`

	// AuthDir is the directory where authentication token files are stored.
	AuthDir string `yaml:"auth-dir" json:"-"`

	// Debug enables or disables debug-level logging and other debug features.
	Debug bool `yaml:"debug" json:"debug"`

	// Pprof config controls the optional pprof HTTP debug server.
	Pprof PprofConfig `yaml:"pprof" json:"pprof"`

	// CommercialMode disables high-overhead HTTP middleware features to minimize per-request memory usage.
	CommercialMode bool `yaml:"commercial-mode" json:"commercial-mode"`

	// LoggingToFile controls whether application logs are written to rotating files or stdout.
	LoggingToFile bool `yaml:"logging-to-file" json:"logging-to-file"`

	// LogsMaxTotalSizeMB limits the total size (in MB) of log files under the logs directory.
	// When exceeded, the oldest log files are deleted until within the limit. Set to 0 to disable.
	LogsMaxTotalSizeMB int `yaml:"logs-max-total-size-mb" json:"logs-max-total-size-mb"`

	// LogsRetentionDays removes inactive log files older than the configured number of days.
	// Set to 0 to disable age-based cleanup.
	LogsRetentionDays int `yaml:"logs-retention-days" json:"logs-retention-days"`

	RequestErrorLog     *bool               `yaml:"request-error-log,omitempty" json:"request-error-log"`
	RequestLogRetention RequestLogRetention `yaml:"request-log-retention" json:"request-log-retention"`

	// ErrorLogsMaxFiles limits the number of error log files retained when request logging is disabled.
	// When exceeded, the oldest error log files are deleted. Default is 10. Set to 0 to disable cleanup.
	ErrorLogsMaxFiles int `yaml:"error-logs-max-files" json:"error-logs-max-files"`

	// UsageStatisticsEnabled toggles in-memory usage aggregation; when false, usage data is discarded.
	UsageStatisticsEnabled bool `yaml:"usage-statistics-enabled" json:"usage-statistics-enabled"`

	// UsageStatisticsMemoryMaxDetails caps in-memory detail rows. Zero selects the default cap.
	UsageStatisticsMemoryMaxDetails int `yaml:"usage-statistics-memory-max-details,omitempty" json:"usage-statistics-memory-max-details"`

	// UsageStatisticsMemoryRetentionDays limits detail age in rolling 24-hour periods.
	// Zero disables age-based eviction while the row cap still applies.
	UsageStatisticsMemoryRetentionDays int `yaml:"usage-statistics-memory-retention-days,omitempty" json:"usage-statistics-memory-retention-days"`

	// UsageCorrelationIDMode controls how new usage rows store client-supplied IDs.
	UsageCorrelationIDMode string `yaml:"usage-correlation-id-mode,omitempty" json:"usage-correlation-id-mode"`

	// UsageStatisticsPersistenceEnabled controls automatic snapshot restore and writes when
	// in-memory collection is enabled. Automatic persistence defaults to off.
	UsageStatisticsPersistenceEnabled *bool `yaml:"usage-statistics-persistence-enabled,omitempty" json:"usage-statistics-persistence-enabled,omitempty"`

	// UsageStatisticsPersistIntervalSeconds controls how often usage statistics
	// are flushed to disk automatically. Set to 0 for restore plus shutdown-only persistence.
	UsageStatisticsPersistIntervalSeconds int `yaml:"usage-statistics-persist-interval-seconds" json:"usage-statistics-persist-interval-seconds"`

	// UsageStatisticsDetailRetentionDays removes detail rows older than this many days before
	// persistence. Set to 0 to retain details without a time limit.
	UsageStatisticsDetailRetentionDays int `yaml:"usage-statistics-detail-retention-days" json:"usage-statistics-detail-retention-days"`

	// UsageStatisticsMaxStorageMB limits the automatic snapshot size by removing the oldest
	// detail rows before persistence. Set to 0 to disable the size limit.
	UsageStatisticsMaxStorageMB int `yaml:"usage-statistics-max-storage-megabytes" json:"usage-statistics-max-storage-megabytes"`

	// UsageBilling selects estimate rules independently from the stored flat prices.
	UsageBilling UsageBillingConfig `yaml:"usage-billing" json:"usage-billing"`

	// UsagePricing defines shared per-model prices for usage cost aggregation.
	UsagePricing UsagePricingConfig `yaml:"usage-pricing" json:"usage-pricing"`

	// DisableCooling disables quota cooldown scheduling when true.
	DisableCooling bool `yaml:"disable-cooling" json:"disable-cooling"`

	// SaveCooldownStatus stores active cooldowns separately from credential files.
	SaveCooldownStatus            bool `yaml:"save-cooldown-status" json:"save-cooldown-status"`
	TransientErrorCooldownSeconds int  `yaml:"transient-error-cooldown-seconds" json:"transient-error-cooldown-seconds"`
	// An absent provider retains its legacy quota scope.
	ModelLevelCooling map[string]bool `yaml:"model-level-cooling" json:"model-level-cooling"`

	// NoCooldownStatusCodes lists HTTP status codes that should record failures without scheduling auth/model cooldowns.
	NoCooldownStatusCodes []int `yaml:"no-cooldown-status-codes" json:"no-cooldown-status-codes"`

	// FixedErrorCooldowns overrides auth/model cooldown duration for matching status and error text.
	FixedErrorCooldowns []FixedErrorCooldownRule `yaml:"fixed-error-cooldowns" json:"fixed-error-cooldowns"`

	// NonRetryableErrors marks stable request errors that should not trigger credential or request-round retry.
	NonRetryableErrors []NonRetryableErrorRule `yaml:"non-retryable-errors" json:"non-retryable-errors"`

	// OAuthRequestScopedErrors supplies optional provider rules for OAuth credentials.
	// Nonempty credential rules take precedence. Missing/empty lists are inactive.
	OAuthRequestScopedErrors map[string][]RequestScopedErrorRule `yaml:"oauth-request-scoped-errors,omitempty" json:"oauth-request-scoped-errors,omitempty"`

	// AuthModelExclusions removes models from matching credentials before registry registration.
	AuthModelExclusions []AuthModelExclusionRule `yaml:"auth-model-exclusions" json:"auth-model-exclusions"`

	// DisabledImageGenerationToolAction controls text requests that carry an image_generation tool for credentials with image generation disabled.
	DisabledImageGenerationToolAction string `yaml:"disabled-image-generation-tool-action" json:"disabled-image-generation-tool-action"`

	// DisabledImageGenerationToolFallback routes image_generation tool requests to image-capable Codex credentials before applying the action.
	DisabledImageGenerationToolFallback bool `yaml:"disabled-image-generation-tool-fallback" json:"disabled-image-generation-tool-fallback"`

	// DisabledImageGenerationToolError defines the response returned when the disabled image_generation tool action is error.
	DisabledImageGenerationToolError DisabledImageGenerationToolErrorConfig `yaml:"disabled-image-generation-tool-error" json:"disabled-image-generation-tool-error"`

	// RequestBodyAudit blocks API requests whose raw body contains configured byte keywords.
	RequestBodyAudit RequestBodyAuditConfig `yaml:"request-body-audit" json:"request-body-audit"`

	// AuthAutoRefreshWorkers overrides the size of the core auth auto-refresh worker pool.
	// When <= 0, the default worker count is used.
	AuthAutoRefreshWorkers int `yaml:"auth-auto-refresh-workers" json:"auth-auto-refresh-workers"`

	// RequestRetry defines additional request rounds after a retryable execution failure.
	RequestRetry int `yaml:"request-retry" json:"request-retry"`
	// MaxRetryCredentials defines the maximum number of credentials to try in each request round.
	// Set to 0 or a negative value to try all available credentials in the target priority.
	MaxRetryCredentials int `yaml:"max-retry-credentials" json:"max-retry-credentials"`
	// MaxRetryInterval defines the maximum wait time in seconds for target-priority cooldown recovery.
	MaxRetryInterval int `yaml:"max-retry-interval" json:"max-retry-interval"`

	// QuotaExceeded defines the behavior when a quota is exceeded.
	QuotaExceeded QuotaExceeded `yaml:"quota-exceeded" json:"quota-exceeded"`

	// AuthMaintenance controls optional background handling of broken or exhausted auth files.
	AuthMaintenance AuthMaintenanceConfig `yaml:"auth-maintenance" json:"auth-maintenance"`

	// Routing controls credential selection behavior.
	Routing RoutingConfig `yaml:"routing" json:"routing"`

	// WebsocketAuth applies client authentication to the Google AI Studio WebSocket gateway (/v1/ws).
	// Enabling it at runtime disconnects existing gateway clients. Codex Responses and Realtime authenticate separately.
	WebsocketAuth bool `yaml:"ws-auth" json:"ws-auth"`

	// AntigravitySignatureCacheEnabled controls whether signature cache validation is enabled for thinking blocks.
	// When true (default), cached signatures are preferred and validated.
	// When false, client signatures are used directly after normalization (bypass mode).
	AntigravitySignatureCacheEnabled *bool `yaml:"antigravity-signature-cache-enabled,omitempty" json:"antigravity-signature-cache-enabled,omitempty"`

	AntigravitySignatureBypassStrict *bool `yaml:"antigravity-signature-bypass-strict,omitempty" json:"antigravity-signature-bypass-strict,omitempty"`

	// GeminiKey defines Gemini API key configurations with optional routing overrides.
	GeminiKey []GeminiKey `yaml:"gemini-api-key" json:"gemini-api-key"`

	// InteractionsKey defines native Google Interactions API key configurations.
	InteractionsKey []GeminiKey `yaml:"interactions-api-key" json:"interactions-api-key"`

	// Codex defines a list of Codex API key configurations as specified in the YAML configuration file.
	CodexKey []CodexKey `yaml:"codex-api-key" json:"codex-api-key"`
	MetaKey  []MetaKey  `yaml:"meta-api-key,omitempty" json:"meta-api-key,omitempty"`
	XAIKey   []XAIKey   `yaml:"xai-api-key" json:"xai-api-key"`

	// Codex configures provider-wide Codex request behavior.
	Codex CodexConfig `yaml:"codex" json:"codex"`

	// XAI configures provider-wide Grok resource requests and optional identities.
	XAI XAIConfig `yaml:"xai" json:"xai"`

	// ChatGPTWeb configures provider-wide ChatGPT Web credential behavior.
	ChatGPTWeb     ChatGPTWebConfig      `yaml:"chatgpt-web" json:"chatgpt-web"`
	SentinelSolver sentinelconfig.Server `yaml:"sentinel-solver,omitempty" json:"sentinel-solver"`

	// CodexHeaderDefaults configures canonical software identity and fallback
	// feature headers for Codex OAuth model requests.
	CodexHeaderDefaults CodexHeaderDefaults `yaml:"codex-header-defaults" json:"codex-header-defaults"`

	// CodexFingerprint controls optional browser-style request fingerprinting for Codex upstreams.
	CodexFingerprint CodexFingerprintConfig `yaml:"codex-fingerprint" json:"codex-fingerprint"`

	// CodexCustomModels defines additional Codex OAuth/file-backed models.
	CodexCustomModels []CodexCustomModel `yaml:"codex-custom-models,omitempty" json:"codex-custom-models,omitempty"`

	// ClaudeKey defines a list of Claude API key configurations as specified in the YAML configuration file.
	ClaudeKey []ClaudeKey `yaml:"claude-api-key" json:"claude-api-key"`

	// ClaudeHeaderDefaults configures default header values for Claude API requests.
	// These are used as fallbacks when the client does not send its own headers.
	ClaudeHeaderDefaults ClaudeHeaderDefaults `yaml:"claude-header-defaults" json:"claude-header-defaults"`

	// OpenAICompatibility defines OpenAI API compatibility configurations for external providers.
	OpenAICompatibility []OpenAICompatibility `yaml:"openai-compatibility" json:"openai-compatibility"`

	// VertexCompatAPIKey defines Vertex AI-compatible API key configurations for third-party providers.
	// Used for services that use Vertex AI-style paths but with simple API key authentication.
	VertexCompatAPIKey []VertexCompatKey `yaml:"vertex-api-key" json:"vertex-api-key"`

	// OAuthExcludedModels defines per-provider global model exclusions applied to OAuth/file-backed auth entries.
	OAuthExcludedModels map[string][]string `yaml:"oauth-excluded-models,omitempty" json:"oauth-excluded-models,omitempty"`

	// OAuthSettings customizes advertised OAuth model context windows per channel.
	OAuthSettings map[string][]OAuthModelSetting `yaml:"oauth-settings,omitempty" json:"oauth-settings,omitempty"`

	// OAuthModelAlias defines global model name aliases for OAuth/file-backed auth channels.
	// These aliases affect both model listing and model routing for supported channels:
	// vertex, aistudio, antigravity, claude, codex, kimi, xai.
	//
	// NOTE: This does not apply to existing per-credential model alias features under:
	// gemini-api-key, interactions-api-key, codex-api-key, claude-api-key, openai-compatibility, and vertex-api-key.
	OAuthModelAlias map[string][]OAuthModelAlias `yaml:"oauth-model-alias,omitempty" json:"oauth-model-alias,omitempty"`

	// Payload defines default and override rules for provider payload parameters.
	Payload PayloadConfig `yaml:"payload" json:"payload"`

	// SourceETag follows the exact YAML bytes behind an editable or published
	// snapshot. It is not part of the configuration or the runtime digest.
	SourceETag string `yaml:"-" json:"-"`

	// A startup rewrite needs a version-bound notification after the
	// watcher starts. A later edit cannot inherit this notification.
	migrationSourceETag    string `yaml:"-" json:"-"`
	legacyMigrationPending bool   `yaml:"-" json:"-"`
}

// RuntimeApplyResult describes whether a persisted configuration was fully
// applied to the running process. RestartFields contains settings that were
// saved but intentionally left unchanged until the next process start.
type RuntimeApplyResult struct {
	RestartRequired bool     `json:"restart_required"`
	RestartFields   []string `json:"restart_fields,omitempty"`
	Applied         bool     `json:"applied"`
	Deduplicated    bool     `json:"deduplicated,omitempty"`
}

// Clone creates an independent configuration snapshot. Configuration holders
// use this before crossing subsystem boundaries so management edits cannot
// mutate a live runtime configuration through a shared pointer.
func Clone(input *Config) (*Config, error) {
	if input == nil {
		return nil, nil
	}
	// Use YAML rather than JSON because startup and management-only fields such
	// as host, port, auth-dir and remote-management are intentionally excluded
	// from JSON responses but still belong to a complete runtime snapshot.
	// Child keys can outnumber all other configuration objects by orders
	// of magnitude. Copy their typed fields once instead of building a large
	// intermediate YAML tree for each immutable snapshot.
	data, errMarshal := yaml.Marshal(withoutChannelKeys(input))
	if errMarshal != nil {
		return nil, fmt.Errorf("clone config: marshal: %w", errMarshal)
	}
	var snapshot Config
	if errDecode := yaml.Unmarshal(data, &snapshot); errDecode != nil {
		return nil, fmt.Errorf("clone config: decode: %w", errDecode)
	}
	for i := range snapshot.OpenAICompatibility {
		snapshot.OpenAICompatibility[i].APIKeyEntries = cloneChannelKeys(input.OpenAICompatibility[i].APIKeyEntries)
	}
	// State lengths use nil for inheritance and an empty list for no limit.
	// YAML roundtrips collapse that distinction for non-pointer slices.
	snapshot.Codex.StateOverride = input.Codex.StateOverride.clone()
	snapshot.SourceETag = input.SourceETag
	snapshot.migrationSourceETag = input.migrationSourceETag
	snapshot.legacyMigrationPending = input.legacyMigrationPending
	if errReplace := snapshot.validatePayloadReplacements(); errReplace != nil {
		return nil, errReplace
	}
	snapshot.compilePayloadReplacements()
	clonePayloadRawValues(snapshot.Payload.DefaultRaw, input.Payload.DefaultRaw)
	clonePayloadRawValues(snapshot.Payload.OverrideRaw, input.Payload.OverrideRaw)
	snapshot.IndexAPICredentials()
	return &snapshot, nil
}

func clonePayloadRawValues(snapshot, source []PayloadRule) {
	for ruleIndex := range source {
		if ruleIndex >= len(snapshot) || snapshot[ruleIndex].Params == nil {
			continue
		}
		for key, value := range source[ruleIndex].Params {
			switch typed := value.(type) {
			case json.RawMessage:
				snapshot[ruleIndex].Params[key] = append(json.RawMessage(nil), typed...)
			case []byte:
				snapshot[ruleIndex].Params[key] = append([]byte(nil), typed...)
			}
		}
	}
}
