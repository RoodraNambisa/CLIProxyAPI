package config

import (
	"fmt"
	"net/http"
	"strings"
)

const (
	defaultErrorLogsMaxFiles       = 10
	defaultImageCodexModel         = "gpt-5.4"
	defaultNativeGenerationMessage = "Native image generation is not enabled for model {model}"
	defaultNativeEditMessage       = "Native image edit is not enabled for model {model}"
)

// Seed defaults before decoding so explicit zero values override them.
// Mutable defaults belong to this load, including each native model list.
func newConfigWithDefaults(tag string) *Config {
	cfg := &Config{SourceETag: tag}
	cfg.setObservabilityDefaults()
	cfg.ErrorLogsMaxFiles = defaultErrorLogsMaxFiles
	cfg.Pprof.Addr = DefaultPprofAddr
	cfg.RemoteManagement.PanelGitHubRepository = DefaultPanelGitHubRepository
	cfg.RequestBodyAudit.RejectOversize = true
	cfg.RequestBodyAudit.Error = RequestBodyAuditErrorConfig{
		StatusCode: DefaultRequestBodyAuditStatusCode,
		Message:    DefaultRequestBodyAuditMessage,
		Type:       DefaultRequestBodyAuditType,
		Code:       DefaultRequestBodyAuditCode,
	}
	cfg.DisabledImageGenerationToolAction = DisabledImageGenerationToolActionRemove
	cfg.DisabledImageGenerationToolError = DisabledImageGenerationToolErrorConfig{
		StatusCode: DefaultDisabledImageGenerationToolStatusCode,
		Message:    DefaultDisabledImageGenerationToolMessage,
		Type:       DefaultDisabledImageGenerationToolType,
		Code:       DefaultDisabledImageGenerationToolCode,
	}
	cfg.NonRetryableErrors = DefaultNonRetryableErrorRules()
	cfg.Images.CodexModel = defaultImageCodexModel
	cfg.Images.ImageModel = defaultImageModel
	cfg.Images.ChatGPTWeb.UpstreamModel = DefaultChatGPTWebImageUpstreamModel
	cfg.Images.Native.Generations.Models = DefaultCodexImageModels()
	cfg.Images.Native.Generations.UnsupportedModelStatusCode = http.StatusBadRequest
	cfg.Images.Native.Generations.UnsupportedModelMessage = defaultNativeGenerationMessage
	cfg.Images.Native.Edits.Models = DefaultCodexImageModels()
	cfg.Images.Native.Edits.UnsupportedModelStatusCode = http.StatusBadRequest
	cfg.Images.Native.Edits.UnsupportedModelMessage = defaultNativeEditMessage
	cfg.CodexFingerprint.DefaultMode = DefaultCodexFingerprintMode
	cfg.CodexFingerprint.SessionIdentityPoolSize = DefaultCodexSessionIdentityPoolSize
	cfg.XAI.SessionIdentityPoolSize = DefaultXAISessionIdentityPoolSize
	cfg.Images.EnableNAggregation = new(false)
	cfg.Images.UnsupportedStatusCode = http.StatusBadRequest
	return cfg
}

func (cfg *Config) validateRequestPolicies() error {
	if err := cfg.ValidateNetwork(); err != nil {
		return err
	}
	if err := cfg.ValidateCredentialWeights(); err != nil {
		return err
	}
	if err := cfg.ValidateCredentialRequestRetries(); err != nil {
		return err
	}
	if err := cfg.ValidateRequestScopedErrorRules(); err != nil {
		return err
	}
	if err := cfg.ValidateCooldownPolicy(); err != nil {
		return err
	}
	return cfg.ValidateAdmission()
}

func (cfg *Config) validateUpstreamPolicies() error {
	if _, err := cfg.Codex.StreamBootstrapDuration(); err != nil {
		return err
	}
	if _, _, err := cfg.Client.Codex.WebSearchResultCache.Policy(); err != nil {
		return err
	}
	if err := cfg.ValidateCodexServiceTiers(); err != nil {
		return err
	}
	if err := cfg.ValidateCodexQuotaAutoDisable(); err != nil {
		return err
	}
	if err := cfg.ValidateCodexBaseURL(); err != nil {
		return err
	}
	if err := cfg.ValidateCodexStateOverride(); err != nil {
		return err
	}
	if err := cfg.ValidateTimeContext(); err != nil {
		return err
	}
	if err := cfg.ValidateProxyIP(); err != nil {
		return err
	}
	return cfg.ValidateCodexResponseGuard()
}

func (cfg *Config) validateModelSettings() error {
	if err := cfg.ValidateResponseModelRewrite(); err != nil {
		return err
	}
	if err := cfg.ValidateModelContextLengths(); err != nil {
		return err
	}
	if err := cfg.Models.Validate(); err != nil {
		return err
	}
	if err := cfg.ValidateModelThinking(); err != nil {
		return err
	}
	return cfg.ValidateModelInputModalities()
}

func (m *RemoteManagement) normalizePanelSettings() error {
	m.PanelGitHubRepository = strings.TrimSpace(m.PanelGitHubRepository)
	if m.PanelGitHubRepository == "" {
		m.PanelGitHubRepository = DefaultPanelGitHubRepository
	}
	accessPath, err := NormalizeManagementAccessPath(m.AccessPath)
	if err != nil {
		return fmt.Errorf("invalid remote-management.access-path: %w", err)
	}
	m.AccessPath = accessPath
	return nil
}

func (cfg *Config) normalizeProviderSettings() error {
	var err error
	if cfg.Codex.TurnStatePolicy, err = NormalizeCodexTurnStatePolicy(cfg.Codex.TurnStatePolicy); err != nil {
		return err
	}
	if cfg.Codex.UpstreamRequestCompression, err = NormalizeCodexRequestCompression(cfg.Codex.UpstreamRequestCompression); err != nil {
		return err
	}
	if cfg.CodexFingerprint.DefaultMode, err = NormalizeCodexFingerprintMode(cfg.CodexFingerprint.DefaultMode); err != nil {
		return err
	}
	if cfg.CodexFingerprint.SessionIdentityPoolSize < 1 || cfg.CodexFingerprint.SessionIdentityPoolSize > MaxCodexSessionIdentityPoolSize {
		return fmt.Errorf("codex-fingerprint.session-identity-pool-size must be between 1 and %d", MaxCodexSessionIdentityPoolSize)
	}
	if err = cfg.XAI.Validate(); err != nil {
		return err
	}
	if err = cfg.ValidateMetaKeys(); err != nil {
		return err
	}
	return cfg.ValidateXAIKeys()
}

func (cfg *Config) normalizeImageAndStreamSettings() error {
	images := &cfg.Images
	images.CodexModel = strings.TrimSpace(images.CodexModel)
	if images.CodexModel == "" {
		images.CodexModel = defaultImageCodexModel
	}
	images.ImageModel = images.ResolvedImageModel()
	images.ImageModels = normalizeStringList(images.ImageModels)
	images.ChatGPTWeb.ImageModels = normalizeStringList(images.ChatGPTWeb.ImageModels)
	formats, err := images.NormalizedChatGPTWebModelOutputFormats()
	if err != nil {
		return err
	}
	images.ChatGPTWeb.ModelOutputFormats = formats
	usage := &cfg.ChatGPTWeb.ImageUsage
	if err = usage.ValidateModelProfiles(*images); err != nil {
		return err
	}
	usage.ModelProfiles = usage.ResolvedModelProfiles()
	usage.EstimationProfile = usage.ResolvedEstimationProfile()
	images.ChatGPTWeb.UpstreamModel = images.ChatGPTWeb.ResolvedUpstreamModel()
	if err = images.ValidateRequestTimeouts(); err != nil {
		return err
	}
	if err = images.ChatGPTWeb.Validate(); err != nil {
		return err
	}
	if images.EnableNAggregation == nil {
		images.EnableNAggregation = new(false)
	}
	if images.EnableStreamFlush == nil {
		images.EnableStreamFlush = new(true)
	}
	if images.UnsupportedStatusCode < http.StatusBadRequest || images.UnsupportedStatusCode > 599 {
		images.UnsupportedStatusCode = http.StatusBadRequest
	}
	normalizeNativeImageEndpointConfig(&images.Native.Generations, defaultNativeGenerationMessage)
	normalizeNativeImageEndpointConfig(&images.Native.Edits, defaultNativeEditMessage)
	cfg.Streaming.StreamFlushIntervalMS = max(0, cfg.Streaming.StreamFlushIntervalMS)
	cfg.Streaming.StreamFlushMinBytes = max(0, cfg.Streaming.StreamFlushMinBytes)
	images.StreamFlushIntervalMS = max(0, images.StreamFlushIntervalMS)
	images.StreamFlushMinBytes = max(0, images.StreamFlushMinBytes)
	return nil
}

func (cfg *Config) normalizeObservability() error {
	cfg.Pprof.Addr = strings.TrimSpace(cfg.Pprof.Addr)
	if cfg.Pprof.Addr == "" {
		cfg.Pprof.Addr = DefaultPprofAddr
	}
	if err := cfg.ValidateLogPolicy(); err != nil {
		return err
	}
	cfg.LogsMaxTotalSizeMB = max(0, cfg.LogsMaxTotalSizeMB)
	cfg.LogsRetentionDays = max(0, cfg.LogsRetentionDays)
	if cfg.ErrorLogsMaxFiles < 0 {
		cfg.ErrorLogsMaxFiles = defaultErrorLogsMaxFiles
	}
	cfg.UsageCorrelationIDMode = strings.ToLower(strings.TrimSpace(cfg.UsageCorrelationIDMode))
	switch cfg.UsageCorrelationIDMode {
	case "":
		cfg.UsageCorrelationIDMode = "masked"
	case "masked", "raw", "off":
	default:
		return fmt.Errorf("usage-correlation-id-mode must be masked, raw or off")
	}
	cfg.UsageStatisticsPersistIntervalSeconds = max(0, cfg.UsageStatisticsPersistIntervalSeconds)
	cfg.UsageStatisticsDetailRetentionDays = max(0, cfg.UsageStatisticsDetailRetentionDays)
	cfg.UsageStatisticsMaxStorageMB = max(0, cfg.UsageStatisticsMaxStorageMB)
	return nil
}

func (cfg *Config) normalizeUsageCosts() error {
	if err := cfg.UsageBilling.Validate(); err != nil {
		return err
	}
	pricing, err := NormalizeUsagePricing(cfg.UsagePricing)
	if err != nil {
		return err
	}
	cfg.UsagePricing = pricing
	return nil
}

func (cfg *Config) normalizeChatGPTWebSettings() error {
	web := &cfg.ChatGPTWeb
	web.UsageCache.Path = strings.TrimSpace(web.UsageCache.Path)
	web.ImageUsage.AutoOutputQuality = strings.ToLower(strings.TrimSpace(web.ImageUsage.AutoOutputQuality))
	web.LoginProxy.URLTemplate = strings.TrimSpace(web.LoginProxy.URLTemplate)
	web.LoginProxy.PlaceholderCharset = strings.TrimSpace(web.LoginProxy.PlaceholderCharset)
	if err := web.Validate(); err != nil {
		return err
	}
	return cfg.ValidateSentinelSolver()
}

func (cfg *Config) normalizeRequestPolicies() error {
	cfg.MaxRetryCredentials = max(0, cfg.MaxRetryCredentials)
	if err := cfg.NormalizeRouting(); err != nil {
		return err
	}
	if err := cfg.NormalizeProxyConfiguration(); err != nil {
		return err
	}
	cfg.NoCooldownStatusCodes = NormalizeStatusCodes(cfg.NoCooldownStatusCodes)
	cfg.FixedErrorCooldowns = NormalizeFixedErrorCooldowns(cfg.FixedErrorCooldowns)
	rewrites, err := NormalizeErrorResponseRewrites(cfg.ErrorResponseRewrites)
	if err != nil {
		return err
	}
	cfg.ErrorResponseRewrites = rewrites
	cfg.NonRetryableErrors = NormalizeNonRetryableErrorRules(cfg.NonRetryableErrors)
	cfg.AuthModelExclusions = NormalizeAuthModelExclusionRules(cfg.AuthModelExclusions)
	if err = cfg.NormalizeDisabledImageGenerationTool(); err != nil {
		return err
	}
	cfg.RequestBodyRelease = NormalizeRequestBodyRelease(cfg.RequestBodyRelease)
	cfg.NormalizeRequestBodyAudit()
	return nil
}

func (cfg *Config) sanitizeProviders() {
	cfg.SanitizeGeminiKeys()
	cfg.SanitizeInteractionsKeys()
	cfg.SanitizeVertexCompatKeys()
	cfg.SanitizeCodexKeys()
	cfg.SanitizeXAIKeys()
	cfg.SanitizeMetaKeys()
	cfg.SanitizeCodexHeaderDefaults()
	cfg.SanitizeCodexCustomModels()
	cfg.SanitizeClaudeHeaderDefaults()
	cfg.SanitizeClaudeKeys()
	cfg.SanitizeOpenAICompatibility()
	cfg.OAuthExcludedModels = NormalizeOAuthExcludedModels(cfg.OAuthExcludedModels)
	cfg.SanitizeOAuthModelAlias()
	cfg.SanitizeOAuthSettings()
}
