package config

import (
	"fmt"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	"gopkg.in/yaml.v3"
)

// ChatGPTWebConfig configures ChatGPT Web credential, usage, and Sentinel behavior.
type ChatGPTWebConfig struct {
	// TLSTrustAnchorsEnabled controls the optional Chrome 146 trust_anchors extension.
	// Omitted values select the original dependency template.
	TLSTrustAnchorsEnabled *bool `yaml:"tls-trust-anchors-enabled,omitempty" json:"tls-trust-anchors-enabled,omitempty"`
	// AutoRelogin starts a background password login after a terminal refresh failure.
	AutoRelogin bool `yaml:"auto-relogin" json:"auto-relogin"`
	// SessionCookieRefreshOnTokenFailure allows incomplete password credentials to refresh access tokens with a complete session cookie.
	SessionCookieRefreshOnTokenFailure bool `yaml:"session-cookie-refresh-on-token-failure" json:"session-cookie-refresh-on-token-failure"`
	// ForceSessionRefreshOnImport queues a background refresh for session-backed imports even when their access token is still valid.
	// An omitted value remains enabled for backward compatibility.
	ForceSessionRefreshOnImport *bool `yaml:"force-session-refresh-on-import,omitempty" json:"force-session-refresh-on-import,omitempty"`
	// Import controls the shared local import pool and optional post-upload maintenance.
	Import ChatGPTWebImportConfig `yaml:"import,omitempty" json:"import,omitempty"`
	// AutoDeleteDeadAuths removes credentials whose lifecycle is permanently dead.
	AutoDeleteDeadAuths bool `yaml:"auto-delete-dead-auths" json:"auto-delete-dead-auths"`
	// InvalidPasskeyResponseAsDead allows exhausted Passkey-only recovery to mark the credential dead.
	InvalidPasskeyResponseAsDead bool `yaml:"invalid-passkey-response-as-dead" json:"invalid-passkey-response-as-dead"`
	// API798AutoLoginEnabled allows legacy auto credentials with no Passkey or password to use an API798 mailbox URL.
	API798AutoLoginEnabled bool `yaml:"api798-auto-login-enabled" json:"api798-auto-login-enabled"`
	// AutoDeleteDeadPriorities limits dead credential deletion to these priorities.
	// An empty list matches every priority.
	AutoDeleteDeadPriorities []int `yaml:"auto-delete-dead-priorities,omitempty" json:"auto-delete-dead-priorities,omitempty"`
	// AutoReloginMaxRetries limits retries after the initial background login attempt.
	AutoReloginMaxRetries *int `yaml:"auto-relogin-max-retries,omitempty" json:"auto-relogin-max-retries,omitempty"`
	// AutoReloginJitterPercent applies symmetric jitter to background retry delays.
	AutoReloginJitterPercent *int `yaml:"auto-relogin-jitter-percent,omitempty" json:"auto-relogin-jitter-percent,omitempty"`
	// AutoReloginWorkers controls concurrent background re-login attempts.
	AutoReloginWorkers *int `yaml:"auto-relogin-workers,omitempty" json:"auto-relogin-workers,omitempty"`
	// AutoReloginQueueSize bounds queued and running background re-login generations.
	AutoReloginQueueSize *int `yaml:"auto-relogin-queue-size,omitempty" json:"auto-relogin-queue-size,omitempty"`
	// ManualReloginConcurrency bounds management re-login operations without adding a server-side wait queue.
	ManualReloginConcurrency *int `yaml:"manual-relogin-concurrency,omitempty" json:"manual-relogin-concurrency,omitempty"`
	// Timezone is the browser IANA timezone sent to ChatGPT Web.
	Timezone string `yaml:"timezone,omitempty" json:"timezone,omitempty"`
	// TimezoneOffsetMinutes overrides the browser offset. Omitted values follow Timezone and DST.
	TimezoneOffsetMinutes *int                          `yaml:"timezone-offset-minutes,omitempty" json:"timezone-offset-minutes,omitempty"`
	BrowserRegion         ChatGPTWebBrowserRegionConfig `yaml:"browser-region,omitempty" json:"browser-region,omitempty"`
	// EstimateTokenUsage controls local tiktoken usage estimation for Web responses.
	// An omitted value remains enabled for backward compatibility.
	EstimateTokenUsage *bool                       `yaml:"estimate-token-usage,omitempty" json:"estimate-token-usage,omitempty"`
	UsageCache         ChatGPTWebUsageCacheConfig  `yaml:"usage-cache,omitempty" json:"usage-cache,omitempty"`
	ImageUsage         ChatGPTWebImageUsageConfig  `yaml:"image-usage,omitempty" json:"image-usage,omitempty"`
	LoginProxy         ChatGPTWebLoginProxyConfig  `yaml:"login-proxy,omitempty" json:"login-proxy,omitempty"`
	AccountInfo        ChatGPTWebAccountInfoConfig `yaml:"account-info,omitempty" json:"account-info,omitempty"`

	Sentinel ChatGPTWebSentinelConfig `yaml:"sentinel" json:"sentinel"`
}

// ResolvedChatGPTWebAutoReloginConfig contains effective background re-login values.
type ResolvedChatGPTWebAutoReloginConfig struct {
	MaxRetries    int
	JitterPercent int
	Workers       int
	QueueSize     int
}

// ResolvedAutoRelogin returns effective background re-login settings.
func (cfg ChatGPTWebConfig) ResolvedAutoRelogin() ResolvedChatGPTWebAutoReloginConfig {
	resolved := ResolvedChatGPTWebAutoReloginConfig{
		MaxRetries:    DefaultChatGPTWebAutoReloginMaxRetries,
		JitterPercent: DefaultChatGPTWebAutoReloginJitterPercent,
		Workers:       DefaultChatGPTWebAutoReloginWorkers,
		QueueSize:     DefaultChatGPTWebAutoReloginQueueSize,
	}
	if cfg.AutoReloginMaxRetries != nil {
		resolved.MaxRetries = *cfg.AutoReloginMaxRetries
	}
	if cfg.AutoReloginJitterPercent != nil {
		resolved.JitterPercent = *cfg.AutoReloginJitterPercent
	}
	if cfg.AutoReloginWorkers != nil {
		resolved.Workers = *cfg.AutoReloginWorkers
	}
	if cfg.AutoReloginQueueSize != nil {
		resolved.QueueSize = *cfg.AutoReloginQueueSize
	}
	return resolved
}

// ResolvedManualReloginConcurrency returns the management re-login operation limit.
func (cfg ChatGPTWebConfig) ResolvedManualReloginConcurrency() int {
	if cfg.ManualReloginConcurrency != nil {
		return *cfg.ManualReloginConcurrency
	}
	return DefaultChatGPTWebManualReloginConcurrency
}

// ResolvedChatGPTWebTimezone contains browser timezone fields sent upstream.
type ResolvedChatGPTWebTimezone struct {
	Timezone      string
	OffsetMinutes int
}

// ResolvedTimezone returns the configured browser timezone and effective offset.
func (cfg ChatGPTWebConfig) ResolvedTimezone(at time.Time) ResolvedChatGPTWebTimezone {
	timezone := strings.TrimSpace(cfg.Timezone)
	if timezone == "" {
		timezone = DefaultChatGPTWebTimezone
	}
	offset := DefaultChatGPTWebTimezoneOffsetMinutes
	if cfg.TimezoneOffsetMinutes != nil {
		offset = *cfg.TimezoneOffsetMinutes
	} else if location, errLoad := loadChatGPTWebTimezone(timezone); errLoad == nil {
		if at.IsZero() {
			at = time.Now()
		}
		_, eastOfUTCSeconds := at.In(location).Zone()
		offset = -eastOfUTCSeconds / 60
	}
	return ResolvedChatGPTWebTimezone{
		Timezone:      timezone,
		OffsetMinutes: offset,
	}
}

// TrustAnchorsEnabled reports whether the original Chrome 146 extension is sent.
func (cfg ChatGPTWebConfig) TrustAnchorsEnabled() bool {
	return cfg.TLSTrustAnchorsEnabled == nil || *cfg.TLSTrustAnchorsEnabled
}

// TokenUsageEstimationEnabled returns whether Web response usage is estimated locally.
func (cfg ChatGPTWebConfig) TokenUsageEstimationEnabled() bool {
	return cfg.EstimateTokenUsage == nil || *cfg.EstimateTokenUsage
}

// ForceSessionRefreshOnImportEnabled reports whether valid session-backed imports are refreshed.
func (cfg ChatGPTWebConfig) ForceSessionRefreshOnImportEnabled() bool {
	return cfg.ForceSessionRefreshOnImport == nil || *cfg.ForceSessionRefreshOnImport
}

// ChatGPTWebImportConfig controls fast local imports and optional background maintenance.
type ChatGPTWebImportConfig struct {
	Workers                       *int  `yaml:"workers,omitempty" json:"workers,omitempty"`
	ValidateModelsAfterUpload     *bool `yaml:"validate-models-after-upload,omitempty" json:"validate-models-after-upload,omitempty"`
	RefreshAccountInfoAfterUpload *bool `yaml:"refresh-account-info-after-upload,omitempty" json:"refresh-account-info-after-upload,omitempty"`
}

// ResolvedChatGPTWebImportConfig contains effective import settings.
type ResolvedChatGPTWebImportConfig struct {
	Workers                       int  `json:"workers"`
	ValidateModelsAfterUpload     bool `json:"validate-models-after-upload"`
	RefreshAccountInfoAfterUpload bool `json:"refresh-account-info-after-upload"`
}

// UnmarshalYAML rejects unknown and null import settings.
func (cfg *ChatGPTWebImportConfig) UnmarshalYAML(node *yaml.Node) error {
	if cfg == nil || node == nil || node.Kind != yaml.MappingNode && node.Kind != yaml.AliasNode {
		return fmt.Errorf("chatgpt-web.import must be an object")
	}
	var effective map[string]any
	if err := node.Decode(&effective); err != nil {
		return fmt.Errorf("chatgpt-web.import: %w", err)
	}
	for name, value := range effective {
		switch name {
		case "workers", "validate-models-after-upload", "refresh-account-info-after-upload":
			if value == nil {
				return fmt.Errorf("chatgpt-web.import.%s must not be null", name)
			}
		default:
			return fmt.Errorf("chatgpt-web.import.%s is not supported", name)
		}
	}
	type plainChatGPTWebImportConfig ChatGPTWebImportConfig
	var decoded plainChatGPTWebImportConfig
	if err := node.Decode(&decoded); err != nil {
		return fmt.Errorf("chatgpt-web.import: %w", err)
	}
	*cfg = ChatGPTWebImportConfig(decoded)
	return nil
}

// Resolved returns effective upload and maintenance settings.
func (cfg ChatGPTWebImportConfig) Resolved() ResolvedChatGPTWebImportConfig {
	resolved := ResolvedChatGPTWebImportConfig{Workers: DefaultChatGPTWebImportWorkers}
	if cfg.Workers != nil {
		resolved.Workers = *cfg.Workers
	}
	if cfg.ValidateModelsAfterUpload != nil {
		resolved.ValidateModelsAfterUpload = *cfg.ValidateModelsAfterUpload
	}
	if cfg.RefreshAccountInfoAfterUpload != nil {
		resolved.RefreshAccountInfoAfterUpload = *cfg.RefreshAccountInfoAfterUpload
	}
	return resolved
}

// Validate rejects unsupported import worker counts.
func (cfg ChatGPTWebImportConfig) Validate() error {
	workers := cfg.Resolved().Workers
	if workers < 1 || workers > MaxChatGPTWebImportWorkers {
		return fmt.Errorf("chatgpt-web.import.workers must be between 1 and %d", MaxChatGPTWebImportWorkers)
	}
	return nil
}

// ChatGPTWebUsageCacheConfig controls optional disk spill for compact usage projections.
type ChatGPTWebUsageCacheConfig struct {
	Enabled                  *bool  `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	DiskThresholdMB          *int64 `yaml:"disk-threshold-mb,omitempty" json:"disk-threshold-mb,omitempty"`
	MaxDiskSizeMB            *int64 `yaml:"max-disk-size-mb,omitempty" json:"max-disk-size-mb,omitempty"`
	ResourceGuardEnabled     *bool  `yaml:"resource-guard-enabled,omitempty" json:"resource-guard-enabled,omitempty"`
	MinAvailableDiskMB       *int64 `yaml:"min-available-disk-mb,omitempty" json:"min-available-disk-mb,omitempty"`
	MaxFilesystemUsedPercent *int   `yaml:"max-filesystem-used-percent,omitempty" json:"max-filesystem-used-percent,omitempty"`
	OrphanRetentionMinutes   *int   `yaml:"orphan-retention-minutes,omitempty" json:"orphan-retention-minutes,omitempty"`
	Path                     string `yaml:"path,omitempty" json:"path,omitempty"`
}

// ResolvedChatGPTWebUsageCacheConfig contains effective usage-cache values.
type ResolvedChatGPTWebUsageCacheConfig struct {
	Enabled                  bool   `json:"enabled"`
	DiskThresholdMB          int64  `json:"disk-threshold-mb"`
	MaxDiskSizeMB            int64  `json:"max-disk-size-mb"`
	ResourceGuardEnabled     bool   `json:"resource-guard-enabled"`
	MinAvailableDiskMB       int64  `json:"min-available-disk-mb"`
	MaxFilesystemUsedPercent int    `json:"max-filesystem-used-percent"`
	OrphanRetentionMinutes   int    `json:"orphan-retention-minutes"`
	Path                     string `json:"path"`
}

// Resolved returns effective usage-cache settings.
func (cfg ChatGPTWebUsageCacheConfig) Resolved() ResolvedChatGPTWebUsageCacheConfig {
	resolved := ResolvedChatGPTWebUsageCacheConfig{
		DiskThresholdMB:          DefaultChatGPTWebUsageCacheThresholdMB,
		MaxDiskSizeMB:            DefaultChatGPTWebUsageCacheMaxDiskSizeMB,
		ResourceGuardEnabled:     true,
		MinAvailableDiskMB:       DefaultChatGPTWebUsageCacheMinAvailableMB,
		MaxFilesystemUsedPercent: DefaultChatGPTWebUsageCacheMaxUsedPercent,
		Path:                     strings.TrimSpace(cfg.Path),
	}
	if cfg.Enabled != nil {
		resolved.Enabled = *cfg.Enabled
	}
	if cfg.DiskThresholdMB != nil {
		resolved.DiskThresholdMB = *cfg.DiskThresholdMB
	}
	if cfg.MaxDiskSizeMB != nil {
		resolved.MaxDiskSizeMB = *cfg.MaxDiskSizeMB
	}
	if cfg.ResourceGuardEnabled != nil {
		resolved.ResourceGuardEnabled = *cfg.ResourceGuardEnabled
	}
	if cfg.MinAvailableDiskMB != nil {
		resolved.MinAvailableDiskMB = *cfg.MinAvailableDiskMB
	}
	if cfg.MaxFilesystemUsedPercent != nil {
		resolved.MaxFilesystemUsedPercent = *cfg.MaxFilesystemUsedPercent
	}
	if cfg.OrphanRetentionMinutes != nil {
		resolved.OrphanRetentionMinutes = *cfg.OrphanRetentionMinutes
	}
	return resolved
}

// Validate rejects unsafe or internally inconsistent usage-cache settings.
func (cfg ChatGPTWebUsageCacheConfig) Validate() error {
	resolved := cfg.Resolved()
	if resolved.DiskThresholdMB < 1 {
		return fmt.Errorf("chatgpt-web.usage-cache.disk-threshold-mb must be at least 1")
	}
	if resolved.MaxDiskSizeMB < 1 {
		return fmt.Errorf("chatgpt-web.usage-cache.max-disk-size-mb must be at least 1")
	}
	if resolved.DiskThresholdMB > resolved.MaxDiskSizeMB {
		return fmt.Errorf("chatgpt-web.usage-cache.disk-threshold-mb must not exceed max-disk-size-mb")
	}
	if resolved.DiskThresholdMB > MaxChatGPTWebUsageCacheMegabytes ||
		resolved.MaxDiskSizeMB > MaxChatGPTWebUsageCacheMegabytes ||
		resolved.MinAvailableDiskMB > MaxChatGPTWebUsageCacheMegabytes {
		return fmt.Errorf("chatgpt-web.usage-cache size values exceed the supported byte range")
	}
	if resolved.MinAvailableDiskMB < 0 {
		return fmt.Errorf("chatgpt-web.usage-cache.min-available-disk-mb must not be negative")
	}
	if resolved.MaxFilesystemUsedPercent < 1 || resolved.MaxFilesystemUsedPercent > 100 {
		return fmt.Errorf("chatgpt-web.usage-cache.max-filesystem-used-percent must be between 1 and 100")
	}
	if resolved.OrphanRetentionMinutes < 0 || resolved.OrphanRetentionMinutes > MaxChatGPTWebUsageCacheOrphanRetention {
		return fmt.Errorf("chatgpt-web.usage-cache.orphan-retention-minutes must be between 0 and %d", MaxChatGPTWebUsageCacheOrphanRetention)
	}
	return nil
}

// ChatGPTWebImageUsageConfig controls local image token accounting.
type ChatGPTWebImageUsageConfig struct {
	EstimationProfile string                             `yaml:"estimation-profile,omitempty" json:"estimation-profile,omitempty"`
	ModelProfiles     map[string]string                  `yaml:"model-profiles,omitempty" json:"model-profiles,omitempty"`
	AutoOutputQuality string                             `yaml:"auto-output-quality,omitempty" json:"auto-output-quality,omitempty"`
	FallbackUsage     ChatGPTWebImageFallbackUsageConfig `yaml:"fallback-usage,omitempty" json:"fallback-usage,omitempty"`
}

// ChatGPTWebImageFallbackUsageConfig controls fixed image usage returned when estimation is disabled.
type ChatGPTWebImageFallbackUsageConfig struct {
	Enabled           *bool  `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	InputTextTokens   *int64 `yaml:"input-text-tokens,omitempty" json:"input-text-tokens,omitempty"`
	InputImageTokens  *int64 `yaml:"input-image-tokens,omitempty" json:"input-image-tokens,omitempty"`
	OutputTextTokens  *int64 `yaml:"output-text-tokens,omitempty" json:"output-text-tokens,omitempty"`
	OutputImageTokens *int64 `yaml:"output-image-tokens,omitempty" json:"output-image-tokens,omitempty"`
}

// ResolvedChatGPTWebImageFallbackUsageConfig contains effective fixed image usage values.
type ResolvedChatGPTWebImageFallbackUsageConfig struct {
	Enabled           bool  `json:"enabled"`
	InputTextTokens   int64 `json:"input-text-tokens"`
	InputImageTokens  int64 `json:"input-image-tokens"`
	OutputTextTokens  int64 `json:"output-text-tokens"`
	OutputImageTokens int64 `json:"output-image-tokens"`
}

// Resolved returns effective fixed image usage values.
func (cfg ChatGPTWebImageFallbackUsageConfig) Resolved() ResolvedChatGPTWebImageFallbackUsageConfig {
	resolved := ResolvedChatGPTWebImageFallbackUsageConfig{
		OutputImageTokens: DefaultChatGPTWebFallbackOutputImageTokens,
	}
	if cfg.Enabled != nil {
		resolved.Enabled = *cfg.Enabled
	}
	if cfg.InputTextTokens != nil {
		resolved.InputTextTokens = *cfg.InputTextTokens
	}
	if cfg.InputImageTokens != nil {
		resolved.InputImageTokens = *cfg.InputImageTokens
	}
	if cfg.OutputTextTokens != nil {
		resolved.OutputTextTokens = *cfg.OutputTextTokens
	}
	if cfg.OutputImageTokens != nil {
		resolved.OutputImageTokens = *cfg.OutputImageTokens
	}
	return resolved
}

// ResolvedAutoOutputQuality returns the local billing quality used for auto output.
func (cfg ChatGPTWebImageUsageConfig) ResolvedAutoOutputQuality() string {
	quality := strings.ToLower(strings.TrimSpace(cfg.AutoOutputQuality))
	if quality == "" {
		return DefaultChatGPTWebAutoOutputQuality
	}
	return quality
}

// Validate rejects unsupported automatic output quality mappings.
func (cfg ChatGPTWebImageUsageConfig) Validate() error {
	if profile := cfg.ResolvedEstimationProfile(); profile != ChatGPTWebImageUsageByModel && !validChatGPTWebImageUsageProfile(profile) {
		return fmt.Errorf("chatgpt-web.image-usage.estimation-profile must be by-model, gpt-image-2, gpt-image-2.5, or gpt-image-2.6")
	}
	if _, err := cfg.NormalizedModelProfiles(); err != nil {
		return err
	}
	switch cfg.ResolvedAutoOutputQuality() {
	case "low", "medium", "high":
	default:
		return fmt.Errorf("chatgpt-web.image-usage.auto-output-quality must be low, medium, or high")
	}
	fallback := cfg.FallbackUsage.Resolved()
	if fallback.InputTextTokens < 0 ||
		fallback.InputImageTokens < 0 ||
		fallback.OutputTextTokens < 0 ||
		fallback.OutputImageTokens < 0 {
		return fmt.Errorf("chatgpt-web.image-usage.fallback-usage token values must not be negative")
	}
	return nil
}

// ChatGPTWebLoginProxyConfig controls a dynamic proxy used only by password login flows.
type ChatGPTWebLoginProxyConfig struct {
	Enabled                   bool   `yaml:"enabled" json:"enabled"`
	URLTemplate               string `yaml:"url-template" json:"url-template,omitempty"`
	PlaceholderCharset        string `yaml:"placeholder-charset,omitempty" json:"placeholder-charset,omitempty"`
	RotateOnRetry             *bool  `yaml:"rotate-on-retry,omitempty" json:"rotate-on-retry,omitempty"`
	RequestAttempts           *int   `yaml:"request-attempts,omitempty" json:"request-attempts,omitempty"`
	FlowAttempts              *int   `yaml:"flow-attempts,omitempty" json:"flow-attempts,omitempty"`
	RetryDelayMilliseconds    *int   `yaml:"retry-delay-milliseconds,omitempty" json:"retry-delay-milliseconds,omitempty"`
	AcquisitionTimeoutSeconds *int   `yaml:"acquisition-timeout-seconds,omitempty" json:"acquisition-timeout-seconds,omitempty"`
}

// ResolvedChatGPTWebLoginProxyConfig contains effective login-only proxy values.
type ResolvedChatGPTWebLoginProxyConfig struct {
	Enabled                   bool   `json:"enabled"`
	URLTemplate               string `json:"url-template"`
	PlaceholderCharset        string `json:"placeholder-charset"`
	RotateOnRetry             bool   `json:"rotate-on-retry"`
	RequestAttempts           int    `json:"request-attempts"`
	FlowAttempts              int    `json:"flow-attempts"`
	RetryDelayMilliseconds    int    `json:"retry-delay-milliseconds"`
	AcquisitionTimeoutSeconds int    `json:"acquisition-timeout-seconds"`
}

// Resolved returns the effective login-only proxy configuration.
func (cfg ChatGPTWebLoginProxyConfig) Resolved() ResolvedChatGPTWebLoginProxyConfig {
	resolved := ResolvedChatGPTWebLoginProxyConfig{
		Enabled:                   cfg.Enabled,
		URLTemplate:               strings.TrimSpace(cfg.URLTemplate),
		PlaceholderCharset:        strings.TrimSpace(cfg.PlaceholderCharset),
		RotateOnRetry:             true,
		RequestAttempts:           DefaultChatGPTWebLoginProxyRequestAttempts,
		FlowAttempts:              DefaultChatGPTWebLoginProxyFlowAttempts,
		RetryDelayMilliseconds:    DefaultChatGPTWebLoginProxyRetryDelayMS,
		AcquisitionTimeoutSeconds: DefaultChatGPTWebLoginProxyTimeoutSeconds,
	}
	if cfg.RotateOnRetry != nil {
		resolved.RotateOnRetry = *cfg.RotateOnRetry
	}
	if cfg.RequestAttempts != nil {
		resolved.RequestAttempts = *cfg.RequestAttempts
	}
	if cfg.FlowAttempts != nil {
		resolved.FlowAttempts = *cfg.FlowAttempts
	}
	if cfg.RetryDelayMilliseconds != nil {
		resolved.RetryDelayMilliseconds = *cfg.RetryDelayMilliseconds
	}
	if cfg.AcquisitionTimeoutSeconds != nil {
		resolved.AcquisitionTimeoutSeconds = *cfg.AcquisitionTimeoutSeconds
	}
	return resolved
}

// Validate rejects invalid login-only proxy templates and retry bounds.
func (cfg ChatGPTWebLoginProxyConfig) Validate() error {
	resolved := cfg.Resolved()
	if _, errCharset := proxyutil.NormalizePlaceholderCharset(resolved.PlaceholderCharset); errCharset != nil {
		return fmt.Errorf("chatgpt-web.login-proxy.placeholder-charset: %w", errCharset)
	}
	if resolved.URLTemplate != "" {
		if _, _, errTemplate := proxyutil.ValidateURLTemplate(resolved.URLTemplate, "", resolved.PlaceholderCharset); errTemplate != nil {
			return fmt.Errorf("chatgpt-web.login-proxy.url-template: %w", errTemplate)
		}
	} else if resolved.Enabled {
		return fmt.Errorf("chatgpt-web.login-proxy.url-template is required when enabled")
	}
	if resolved.RequestAttempts < MinChatGPTWebLoginProxyRequestAttempts ||
		resolved.RequestAttempts > MaxChatGPTWebLoginProxyRequestAttempts {
		return fmt.Errorf(
			"chatgpt-web.login-proxy.request-attempts must be between %d and %d",
			MinChatGPTWebLoginProxyRequestAttempts,
			MaxChatGPTWebLoginProxyRequestAttempts,
		)
	}
	if resolved.FlowAttempts < MinChatGPTWebLoginProxyFlowAttempts ||
		resolved.FlowAttempts > MaxChatGPTWebLoginProxyFlowAttempts {
		return fmt.Errorf(
			"chatgpt-web.login-proxy.flow-attempts must be between %d and %d",
			MinChatGPTWebLoginProxyFlowAttempts,
			MaxChatGPTWebLoginProxyFlowAttempts,
		)
	}
	if resolved.RetryDelayMilliseconds < MinChatGPTWebLoginProxyRetryDelayMS ||
		resolved.RetryDelayMilliseconds > MaxChatGPTWebLoginProxyRetryDelayMS {
		return fmt.Errorf(
			"chatgpt-web.login-proxy.retry-delay-milliseconds must be between %d and %d",
			MinChatGPTWebLoginProxyRetryDelayMS,
			MaxChatGPTWebLoginProxyRetryDelayMS,
		)
	}
	if resolved.AcquisitionTimeoutSeconds < MinChatGPTWebLoginProxyTimeoutSeconds ||
		resolved.AcquisitionTimeoutSeconds > MaxChatGPTWebLoginProxyTimeoutSeconds {
		return fmt.Errorf(
			"chatgpt-web.login-proxy.acquisition-timeout-seconds must be between %d and %d",
			MinChatGPTWebLoginProxyTimeoutSeconds,
			MaxChatGPTWebLoginProxyTimeoutSeconds,
		)
	}
	return nil
}

// Validate checks all ChatGPT Web runtime configuration.
func (cfg ChatGPTWebConfig) Validate() error {
	if err := cfg.BrowserRegion.Validate(); err != nil {
		return err
	}
	relogin := cfg.ResolvedAutoRelogin()
	if relogin.MaxRetries < 0 || relogin.MaxRetries > MaxChatGPTWebAutoReloginRetries {
		return fmt.Errorf("chatgpt-web.auto-relogin-max-retries must be between 0 and %d", MaxChatGPTWebAutoReloginRetries)
	}
	if relogin.JitterPercent < 0 || relogin.JitterPercent > MaxChatGPTWebAutoReloginJitterPercent {
		return fmt.Errorf("chatgpt-web.auto-relogin-jitter-percent must be between 0 and %d", MaxChatGPTWebAutoReloginJitterPercent)
	}
	if relogin.Workers < 1 || relogin.Workers > MaxChatGPTWebAutoReloginWorkers {
		return fmt.Errorf("chatgpt-web.auto-relogin-workers must be between 1 and %d", MaxChatGPTWebAutoReloginWorkers)
	}
	if relogin.QueueSize < 1 || relogin.QueueSize > MaxChatGPTWebAutoReloginQueueSize {
		return fmt.Errorf("chatgpt-web.auto-relogin-queue-size must be between 1 and %d", MaxChatGPTWebAutoReloginQueueSize)
	}
	manualReloginConcurrency := cfg.ResolvedManualReloginConcurrency()
	if manualReloginConcurrency < MinChatGPTWebManualReloginConcurrency {
		return fmt.Errorf(
			"chatgpt-web.manual-relogin-concurrency must be at least %d",
			MinChatGPTWebManualReloginConcurrency,
		)
	}
	timezone := strings.TrimSpace(cfg.Timezone)
	if timezone != "" {
		if _, errLoad := loadChatGPTWebTimezone(timezone); errLoad != nil {
			return fmt.Errorf("chatgpt-web.timezone must be a valid IANA timezone: %w", errLoad)
		}
	}
	if cfg.TimezoneOffsetMinutes != nil &&
		(*cfg.TimezoneOffsetMinutes < MinChatGPTWebTimezoneOffsetMinutes ||
			*cfg.TimezoneOffsetMinutes > MaxChatGPTWebTimezoneOffsetMinutes) {
		return fmt.Errorf(
			"chatgpt-web.timezone-offset-minutes must be between %d and %d",
			MinChatGPTWebTimezoneOffsetMinutes,
			MaxChatGPTWebTimezoneOffsetMinutes,
		)
	}
	if err := cfg.UsageCache.Validate(); err != nil {
		return err
	}
	if err := cfg.ImageUsage.Validate(); err != nil {
		return err
	}
	if err := cfg.LoginProxy.Validate(); err != nil {
		return err
	}
	if err := cfg.Import.Validate(); err != nil {
		return err
	}
	if err := cfg.AccountInfo.Validate(); err != nil {
		return err
	}
	return cfg.Sentinel.Validate()
}

func loadChatGPTWebTimezone(name string) (*time.Location, error) {
	name = strings.TrimSpace(name)
	if location, ok := chatGPTWebTimezoneLocations.Load(name); ok {
		return location.(*time.Location), nil
	}
	location, errLoad := time.LoadLocation(name)
	if errLoad != nil {
		return nil, errLoad
	}
	actual, _ := chatGPTWebTimezoneLocations.LoadOrStore(name, location)
	return actual.(*time.Location), nil
}

// ChatGPTWebAccountInfoConfig controls bounded account profile and image quota refreshes.
type ChatGPTWebAccountInfoConfig struct {
	AutoRefreshEnabled      *bool `yaml:"auto-refresh-enabled,omitempty" json:"auto-refresh-enabled,omitempty"`
	DiagnosticsEnabled      *bool `yaml:"diagnostics-enabled,omitempty" json:"diagnostics-enabled,omitempty"`
	RawQuotaResponseEnabled *bool `yaml:"raw-quota-response-enabled,omitempty" json:"raw-quota-response-enabled,omitempty"`
	RefreshWorkers          *int  `yaml:"refresh-workers,omitempty" json:"refresh-workers,omitempty"`
	RefreshQueueSize        *int  `yaml:"refresh-queue-size,omitempty" json:"refresh-queue-size,omitempty"`
	RefreshTTLMinutes       *int  `yaml:"refresh-ttl-minutes,omitempty" json:"refresh-ttl-minutes,omitempty"`
	PeriodicRefreshMinutes  *int  `yaml:"periodic-refresh-minutes,omitempty" json:"periodic-refresh-minutes,omitempty"`
	RecoveryJitterSeconds   *int  `yaml:"recovery-jitter-seconds,omitempty" json:"recovery-jitter-seconds,omitempty"`
	MaxRetries              *int  `yaml:"max-retries,omitempty" json:"max-retries,omitempty"`
}

// UnmarshalYAML rejects unknown and null account-info settings.
func (cfg *ChatGPTWebAccountInfoConfig) UnmarshalYAML(node *yaml.Node) error {
	if cfg == nil || node == nil {
		return fmt.Errorf("chatgpt-web.account-info must be an object")
	}
	if node.Kind != yaml.MappingNode && node.Kind != yaml.AliasNode {
		return fmt.Errorf("chatgpt-web.account-info must be an object")
	}
	var effective map[string]any
	if err := node.Decode(&effective); err != nil {
		return fmt.Errorf("chatgpt-web.account-info: %w", err)
	}
	for name, value := range effective {
		switch name {
		case "auto-refresh-enabled", "diagnostics-enabled", "raw-quota-response-enabled", "refresh-workers", "refresh-queue-size", "refresh-ttl-minutes", "periodic-refresh-minutes", "recovery-jitter-seconds", "max-retries":
			if value == nil {
				return fmt.Errorf("chatgpt-web.account-info.%s must not be null", name)
			}
		default:
			return fmt.Errorf("chatgpt-web.account-info.%s is not supported", name)
		}
	}
	type plainChatGPTWebAccountInfoConfig ChatGPTWebAccountInfoConfig
	var decoded plainChatGPTWebAccountInfoConfig
	if err := node.Decode(&decoded); err != nil {
		return fmt.Errorf("chatgpt-web.account-info: %w", err)
	}
	*cfg = ChatGPTWebAccountInfoConfig(decoded)
	return nil
}

// ResolvedChatGPTWebAccountInfoConfig contains effective refresh-pool values.
type ResolvedChatGPTWebAccountInfoConfig struct {
	AutoRefreshEnabled      bool `json:"auto-refresh-enabled"`
	DiagnosticsEnabled      bool `json:"diagnostics-enabled"`
	RawQuotaResponseEnabled bool `json:"raw-quota-response-enabled"`
	RefreshWorkers          int  `json:"refresh-workers"`
	RefreshQueueSize        int  `json:"refresh-queue-size"`
	RefreshTTLMinutes       int  `json:"refresh-ttl-minutes"`
	PeriodicRefreshMinutes  int  `json:"periodic-refresh-minutes"`
	RecoveryJitterSeconds   int  `json:"recovery-jitter-seconds"`
	MaxRetries              int  `json:"max-retries"`
	autoRefreshConfigured   bool
}

// AutomaticRefreshEnabled reports the effective automatic refresh setting.
// A zero-value resolved config keeps the historical enabled behavior.
func (cfg ResolvedChatGPTWebAccountInfoConfig) AutomaticRefreshEnabled() bool {
	return !cfg.autoRefreshConfigured || cfg.AutoRefreshEnabled
}

// Resolved returns effective account profile and quota refresh settings.
func (cfg ChatGPTWebAccountInfoConfig) Resolved() ResolvedChatGPTWebAccountInfoConfig {
	resolved := ResolvedChatGPTWebAccountInfoConfig{
		AutoRefreshEnabled:     true,
		RefreshWorkers:         DefaultChatGPTWebAccountInfoWorkers,
		RefreshQueueSize:       DefaultChatGPTWebAccountInfoQueueSize,
		RefreshTTLMinutes:      DefaultChatGPTWebAccountInfoTTLMinutes,
		PeriodicRefreshMinutes: DefaultChatGPTWebAccountInfoPeriodMinutes,
		RecoveryJitterSeconds:  DefaultChatGPTWebAccountInfoJitterSeconds,
		MaxRetries:             DefaultChatGPTWebAccountInfoMaxRetries,
	}
	if cfg.AutoRefreshEnabled != nil {
		resolved.AutoRefreshEnabled = *cfg.AutoRefreshEnabled
		resolved.autoRefreshConfigured = true
	}
	if cfg.DiagnosticsEnabled != nil {
		resolved.DiagnosticsEnabled = *cfg.DiagnosticsEnabled
	}
	if cfg.RawQuotaResponseEnabled != nil {
		resolved.RawQuotaResponseEnabled = *cfg.RawQuotaResponseEnabled
	}
	if cfg.RefreshWorkers != nil {
		resolved.RefreshWorkers = *cfg.RefreshWorkers
	}
	if cfg.RefreshQueueSize != nil {
		resolved.RefreshQueueSize = *cfg.RefreshQueueSize
	}
	if cfg.RefreshTTLMinutes != nil {
		resolved.RefreshTTLMinutes = *cfg.RefreshTTLMinutes
	}
	if cfg.PeriodicRefreshMinutes != nil {
		resolved.PeriodicRefreshMinutes = *cfg.PeriodicRefreshMinutes
	}
	if cfg.RecoveryJitterSeconds != nil {
		resolved.RecoveryJitterSeconds = *cfg.RecoveryJitterSeconds
	}
	if cfg.MaxRetries != nil {
		resolved.MaxRetries = *cfg.MaxRetries
	}
	return resolved
}

// Validate rejects account-info pool values outside their documented bounds.
func (cfg ChatGPTWebAccountInfoConfig) Validate() error {
	resolved := cfg.Resolved()
	if resolved.RefreshWorkers < 1 || resolved.RefreshWorkers > MaxChatGPTWebAccountInfoWorkers {
		return fmt.Errorf("chatgpt-web.account-info.refresh-workers must be between 1 and %d", MaxChatGPTWebAccountInfoWorkers)
	}
	if resolved.RefreshQueueSize < 0 || resolved.RefreshQueueSize > MaxChatGPTWebAccountInfoQueueSize {
		return fmt.Errorf("chatgpt-web.account-info.refresh-queue-size must be between 0 and %d", MaxChatGPTWebAccountInfoQueueSize)
	}
	if resolved.RefreshTTLMinutes < 1 || resolved.RefreshTTLMinutes > MaxChatGPTWebAccountInfoTTLMinutes {
		return fmt.Errorf("chatgpt-web.account-info.refresh-ttl-minutes must be between 1 and %d", MaxChatGPTWebAccountInfoTTLMinutes)
	}
	if resolved.PeriodicRefreshMinutes < 0 || resolved.PeriodicRefreshMinutes > MaxChatGPTWebAccountInfoPeriodMinutes {
		return fmt.Errorf("chatgpt-web.account-info.periodic-refresh-minutes must be between 0 and %d", MaxChatGPTWebAccountInfoPeriodMinutes)
	}
	if resolved.RecoveryJitterSeconds < 0 || resolved.RecoveryJitterSeconds > MaxChatGPTWebAccountInfoJitterSeconds {
		return fmt.Errorf("chatgpt-web.account-info.recovery-jitter-seconds must be between 0 and %d", MaxChatGPTWebAccountInfoJitterSeconds)
	}
	if resolved.MaxRetries < 0 || resolved.MaxRetries > MaxChatGPTWebAccountInfoRetries {
		return fmt.Errorf("chatgpt-web.account-info.max-retries must be between 0 and %d", MaxChatGPTWebAccountInfoRetries)
	}
	return nil
}

// ChatGPTWebSentinelConfig preserves whether values were explicitly configured.
// This matters because disabled and zero-length queue are both valid overrides.
type ChatGPTWebSentinelConfig struct {
	Mode              string                 `yaml:"mode,omitempty" json:"mode,omitempty"`
	Remote            sentinelconfig.Remote  `yaml:"remote,omitempty" json:"remote,omitempty"`
	GoVMCompatibility sentinelcompat.Config  `yaml:"go-vm-compatibility,omitempty" json:"go-vm-compatibility,omitempty"`
	GoVMPolicy        *sentinelcompat.Policy `yaml:"-" json:"-"`
	SDKRuntimeEnabled *bool                  `yaml:"sdk-runtime-enabled,omitempty" json:"sdk-runtime-enabled,omitempty"`
	SDKWorkers        *int                   `yaml:"sdk-workers,omitempty" json:"sdk-workers,omitempty"`
	SDKQueueSize      *int                   `yaml:"sdk-queue-size,omitempty" json:"sdk-queue-size,omitempty"`
	SDKCacheVersions  *int                   `yaml:"sdk-cache-versions,omitempty" json:"sdk-cache-versions,omitempty"`
}

// UnmarshalYAML distinguishes an omitted setting from an explicit null value.
func (cfg *ChatGPTWebSentinelConfig) UnmarshalYAML(node *yaml.Node) error {
	if cfg == nil || node == nil {
		return fmt.Errorf("chatgpt-web.sentinel must be an object")
	}
	if err := validateChatGPTWebSentinelMappingFields(node); err != nil {
		return err
	}
	type plainChatGPTWebSentinelConfig ChatGPTWebSentinelConfig
	var decoded plainChatGPTWebSentinelConfig
	if err := node.Decode(&decoded); err != nil {
		return fmt.Errorf("chatgpt-web.sentinel: %w", err)
	}
	*cfg = ChatGPTWebSentinelConfig(decoded)
	return nil
}

func validateChatGPTWebSentinelMappingFields(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode && node.Kind != yaml.AliasNode {
		return fmt.Errorf("chatgpt-web.sentinel must be an object")
	}
	var effective map[string]any
	if err := node.Decode(&effective); err != nil {
		return fmt.Errorf("chatgpt-web.sentinel: %w", err)
	}
	for name, value := range effective {
		switch name {
		case "sdk-runtime-enabled", "sdk-workers", "sdk-queue-size", "sdk-cache-versions", "go-vm-compatibility", "mode", "remote":
			if value == nil {
				return fmt.Errorf("chatgpt-web.sentinel.%s must not be null", name)
			}
		default:
			return fmt.Errorf("chatgpt-web.sentinel.%s is not supported", name)
		}
	}
	return nil
}

// ResolvedChatGPTWebSentinelConfig contains effective runtime values.
type ResolvedChatGPTWebSentinelConfig struct {
	Mode              string                `json:"mode"`
	Remote            sentinelconfig.Remote `json:"remote"`
	GoVMCompatibility sentinelcompat.Config `json:"go-vm-compatibility"`
	SDKRuntimeEnabled bool                  `json:"sdk-runtime-enabled"`
	SDKWorkers        int                   `json:"sdk-workers"`
	SDKQueueSize      int                   `json:"sdk-queue-size"`
	SDKCacheVersions  int                   `json:"sdk-cache-versions"`
}

// Resolved returns the effective Sentinel SDK configuration.
func (cfg ChatGPTWebSentinelConfig) Resolved() ResolvedChatGPTWebSentinelConfig {
	out := ResolvedChatGPTWebSentinelConfig{
		Mode:              sentinelconfig.Mode(cfg.Mode),
		Remote:            cfg.Remote,
		GoVMCompatibility: cfg.GoVMCompatibility.Resolved(),
		SDKRuntimeEnabled: true,
		SDKQueueSize:      DefaultChatGPTWebSentinelSDKQueueSize,
		SDKCacheVersions:  DefaultChatGPTWebSentinelSDKCacheVersions,
	}
	if cfg.SDKRuntimeEnabled != nil {
		out.SDKRuntimeEnabled = *cfg.SDKRuntimeEnabled
	}
	if cfg.SDKWorkers != nil {
		out.SDKWorkers = *cfg.SDKWorkers
	}
	if cfg.SDKQueueSize != nil {
		out.SDKQueueSize = *cfg.SDKQueueSize
	}
	if cfg.SDKCacheVersions != nil {
		out.SDKCacheVersions = *cfg.SDKCacheVersions
	}
	return out
}

// Validate rejects structurally invalid Sentinel SDK values.
func (cfg ChatGPTWebSentinelConfig) Validate() error {
	if err := cfg.Remote.Validate(cfg.Mode); err != nil {
		return err
	}
	if _, err := sentinelcompat.Compile(cfg.GoVMCompatibility); err != nil {
		return fmt.Errorf("chatgpt-web.sentinel.go-vm-compatibility: %w", err)
	}
	resolved := cfg.Resolved()
	if resolved.SDKWorkers < 0 {
		return fmt.Errorf("chatgpt-web.sentinel.sdk-workers must not be negative")
	}
	if resolved.SDKQueueSize < 0 || resolved.SDKQueueSize > MaxChatGPTWebSentinelSDKQueueSize {
		return fmt.Errorf("chatgpt-web.sentinel.sdk-queue-size must be between 0 and %d", MaxChatGPTWebSentinelSDKQueueSize)
	}
	if resolved.SDKCacheVersions < 1 || resolved.SDKCacheVersions > MaxChatGPTWebSentinelSDKCacheVersions {
		return fmt.Errorf("chatgpt-web.sentinel.sdk-cache-versions must be between 1 and %d", MaxChatGPTWebSentinelSDKCacheVersions)
	}
	return nil
}

func validateChatGPTWebAccountInfoYAML(data []byte) error {
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		return nil
	}
	var envelope struct {
		ChatGPTWeb yaml.Node `yaml:"chatgpt-web"`
	}
	if err := document.Decode(&envelope); err != nil {
		return nil
	}
	if envelope.ChatGPTWeb.Kind != yaml.MappingNode && envelope.ChatGPTWeb.Kind != yaml.AliasNode {
		return nil
	}
	var section struct {
		AccountInfo yaml.Node `yaml:"account-info"`
	}
	if err := envelope.ChatGPTWeb.Decode(&section); err != nil || section.AccountInfo.Kind == 0 {
		return nil
	}
	var accountInfo ChatGPTWebAccountInfoConfig
	if err := section.AccountInfo.Decode(&accountInfo); err != nil {
		return err
	}
	return accountInfo.Validate()
}

func validateChatGPTWebLifecycleOptionsYAML(data []byte) error {
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		return nil
	}
	var envelope struct {
		ChatGPTWeb yaml.Node `yaml:"chatgpt-web"`
	}
	if err := document.Decode(&envelope); err != nil {
		return nil
	}
	if envelope.ChatGPTWeb.Kind != yaml.MappingNode && envelope.ChatGPTWeb.Kind != yaml.AliasNode {
		return nil
	}
	var section struct {
		InvalidPasskeyResponseAsDead yaml.Node `yaml:"invalid-passkey-response-as-dead"`
		API798AutoLoginEnabled       yaml.Node `yaml:"api798-auto-login-enabled"`
	}
	if err := envelope.ChatGPTWeb.Decode(&section); err != nil {
		return nil
	}
	for _, field := range []struct {
		name string
		node yaml.Node
	}{
		{name: "invalid-passkey-response-as-dead", node: section.InvalidPasskeyResponseAsDead},
		{name: "api798-auto-login-enabled", node: section.API798AutoLoginEnabled},
	} {
		if field.node.Kind == 0 {
			continue
		}
		if field.node.Tag == "!!null" {
			return fmt.Errorf("chatgpt-web.%s must not be null", field.name)
		}
		var enabled bool
		if err := field.node.Decode(&enabled); err != nil {
			return fmt.Errorf("chatgpt-web.%s must be a boolean: %w", field.name, err)
		}
	}
	return nil
}

func validateChatGPTWebSentinelYAML(data []byte) error {
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		return nil
	}
	var envelope struct {
		ChatGPTWeb yaml.Node `yaml:"chatgpt-web"`
	}
	if err := document.Decode(&envelope); err != nil {
		return nil
	}
	if envelope.ChatGPTWeb.Kind != yaml.MappingNode && envelope.ChatGPTWeb.Kind != yaml.AliasNode {
		return nil
	}
	var section struct {
		Sentinel yaml.Node `yaml:"sentinel"`
	}
	if err := envelope.ChatGPTWeb.Decode(&section); err != nil || section.Sentinel.Kind == 0 {
		return nil
	}
	var sentinel ChatGPTWebSentinelConfig
	if err := section.Sentinel.Decode(&sentinel); err != nil {
		return err
	}
	return sentinel.Validate()
}
