// Package config provides the public SDK configuration API.
//
// It re-exports the server configuration types and helpers so external projects can
// embed CLIProxyAPI without importing internal packages.
package config

import (
	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

type ThinkingSupport = registry.ThinkingSupport

const MaxModelThinkingBudget = internalconfig.MaxModelThinkingBudget
const DefaultUsageMemoryMaxDetails = internalconfig.DefaultUsageMemoryMaxDetails

type SDKConfig = internalconfig.SDKConfig
type ClientConfig = internalconfig.ClientConfig
type CodexClientConfig = internalconfig.CodexClientConfig
type WebSearchResultCacheConfig = internalconfig.WebSearchResultCacheConfig
type XAIConfig = internalconfig.XAIConfig
type XAIModelRoute = internalconfig.XAIModelRoute
type XAIHeaderDefaults = internalconfig.XAIHeaderDefaults
type APIKeyGroup = internalconfig.APIKeyGroup
type AdmissionQueue = internalconfig.AdmissionQueue
type AdmissionConfig = internalconfig.AdmissionConfig
type APIKeyPriorityList = internalconfig.APIKeyPriorityList

const APIKeyPriorityLimit = internalconfig.APIKeyPriorityLimit

type ProxyPoolConfig = internalconfig.ProxyPoolConfig
type ProxyPoolEntryConfig = internalconfig.ProxyPoolEntryConfig
type ProxyRuleConfig = internalconfig.ProxyRuleConfig
type ProxyRuleTargetConfig = internalconfig.ProxyRuleTargetConfig
type ProxyHealthCheckConfig = internalconfig.ProxyHealthCheckConfig
type ProxyHealthCheckEndpointConfig = internalconfig.ProxyHealthCheckEndpointConfig

const (
	DefaultProxyHealthCheckConcurrency  = internalconfig.DefaultProxyHealthCheckConcurrency
	DefaultProxyHealthCheckTimeout      = internalconfig.DefaultProxyHealthCheckTimeout
	DefaultProxyHealthFailureThreshold  = internalconfig.DefaultProxyHealthFailureThreshold
	DefaultProxyHealthCheckEndpoint     = internalconfig.DefaultProxyHealthCheckEndpoint
	ProxyHealthCheckModeCloudflareTrace = internalconfig.ProxyHealthCheckModeCloudflareTrace
	ProxyHealthCheckModeHTTPStatus      = internalconfig.ProxyHealthCheckModeHTTPStatus
)

type GoogleUltraConfig = internalconfig.GoogleUltraConfig
type Config = internalconfig.Config
type RequestLogRetention = internalconfig.RequestLogRetention
type ObservabilitySettings = internalconfig.ObservabilitySettings
type UsageBillingConfig = internalconfig.UsageBillingConfig
type UsageBillingRule = internalconfig.UsageBillingRule
type UsagePricingConfig = internalconfig.UsagePricingConfig
type UsageModelPrice = internalconfig.UsageModelPrice
type TrustedProxyList = internalconfig.TrustedProxyList
type RuntimeApplyResult = internalconfig.RuntimeApplyResult

type StreamingConfig = internalconfig.StreamingConfig
type CodexServiceTierRule = internalconfig.CodexServiceTierRule
type ServiceTierSettings = internalconfig.ServiceTierSettings

const (
	TierAllowClient   = internalconfig.TierAllowClient
	TierForceStandard = internalconfig.TierForceStandard
	TierForceFast     = internalconfig.TierForceFast
	TierDefaultFast   = internalconfig.TierDefaultFast
)

type CodexFingerprintConfig = internalconfig.CodexFingerprintConfig
type CodexStateOverrideConfig = internalconfig.CodexStateOverrideConfig
type CodexResponseGuardConfig = internalconfig.CodexResponseGuardConfig
type CodexResponseGuardSettings = internalconfig.CodexResponseGuardSettings
type CodexResponseGuardRule = internalconfig.CodexResponseGuardRule
type CodexResponseGuardModelOverride = internalconfig.CodexResponseGuardModelOverride
type CodexStateModelOverride = internalconfig.CodexStateModelOverride
type CodexStatePlanLengths = internalconfig.CodexStatePlanLengths

type CodexQuotaAutoDisableConfig = internalconfig.CodexQuotaAutoDisableConfig
type CodexQuotaAutoDisableRule = internalconfig.CodexQuotaAutoDisableRule
type CodexQuotaAutoDisableCredits = internalconfig.CodexQuotaAutoDisableCredits
type CodexLiveMediaRelayConfig = internalconfig.CodexLiveMediaRelayConfig
type CodexLiveICEServer = internalconfig.CodexLiveICEServer

type ImagesConfig = internalconfig.ImagesConfig
type ChatGPTWebImageConfig = internalconfig.ChatGPTWebImageConfig
type ResolvedChatGPTWebImageConfig = internalconfig.ResolvedChatGPTWebImageConfig
type NativeImagesConfig = internalconfig.NativeImagesConfig
type NativeImageEndpointConfig = internalconfig.NativeImageEndpointConfig
type APIConnectionPool = internalconfig.APIConnectionPool
type ResponseCompressionConfig = internalconfig.ResponseCompressionConfig
type TLSConfig = internalconfig.TLSConfig
type RemoteManagement = internalconfig.RemoteManagement
type AuthMaintenanceConfig = internalconfig.AuthMaintenanceConfig
type RequestBodyReleaseConfig = internalconfig.RequestBodyReleaseConfig
type ErrorResponseRewriteRule = internalconfig.ErrorResponseRewriteRule
type ResponseModelRewriteConfig = internalconfig.ResponseModelRewriteConfig
type ResponseModelRewriteRule = internalconfig.ResponseModelRewriteRule
type DisabledImageGenerationToolErrorConfig = internalconfig.DisabledImageGenerationToolErrorConfig
type NonRetryableErrorRule = internalconfig.NonRetryableErrorRule
type AuthModelExclusionRule = internalconfig.AuthModelExclusionRule
type OAuthModelAlias = internalconfig.OAuthModelAlias
type OAuthModelSetting = internalconfig.OAuthModelSetting
type PayloadConfig = internalconfig.PayloadConfig
type PayloadReplaceRule = internalconfig.PayloadReplaceRule
type PayloadReplaceTarget = internalconfig.PayloadReplaceTarget
type PayloadReplacement = internalconfig.PayloadReplacement
type PayloadRule = internalconfig.PayloadRule
type PayloadFilterRule = internalconfig.PayloadFilterRule
type PayloadModelRule = internalconfig.PayloadModelRule

const (
	LiveMediaDirect                           = internalconfig.LiveMediaDirect
	LiveMediaAuto                             = internalconfig.LiveMediaAuto
	LiveMediaRelay                            = internalconfig.LiveMediaRelay
	DefaultCodexLiveMediaMaxSessions          = internalconfig.DefaultCodexLiveMediaMaxSessions
	MaxCodexLiveMediaSessions                 = internalconfig.MaxCodexLiveMediaSessions
	DefaultCodexFingerprintMode               = internalconfig.DefaultCodexFingerprintMode
	DefaultChatGPTWebAutoReloginMaxRetries    = internalconfig.DefaultChatGPTWebAutoReloginMaxRetries
	DefaultChatGPTWebAutoReloginJitterPercent = internalconfig.DefaultChatGPTWebAutoReloginJitterPercent
	DefaultChatGPTWebAutoReloginWorkers       = internalconfig.DefaultChatGPTWebAutoReloginWorkers
	DefaultChatGPTWebAutoReloginQueueSize     = internalconfig.DefaultChatGPTWebAutoReloginQueueSize
	DefaultChatGPTWebManualReloginConcurrency = internalconfig.DefaultChatGPTWebManualReloginConcurrency
	MaxChatGPTWebAutoReloginRetries           = internalconfig.MaxChatGPTWebAutoReloginRetries
	MaxChatGPTWebAutoReloginJitterPercent     = internalconfig.MaxChatGPTWebAutoReloginJitterPercent
	MaxChatGPTWebAutoReloginWorkers           = internalconfig.MaxChatGPTWebAutoReloginWorkers
	MaxChatGPTWebAutoReloginQueueSize         = internalconfig.MaxChatGPTWebAutoReloginQueueSize
	MinChatGPTWebManualReloginConcurrency     = internalconfig.MinChatGPTWebManualReloginConcurrency
	// Deprecated: this advisory alias is not a validation limit. Use RecommendedMaxChatGPTWebManualReloginConcurrency.
	MaxChatGPTWebManualReloginConcurrency = internalconfig.MaxChatGPTWebManualReloginConcurrency
)

const RecommendedMaxChatGPTWebManualReloginConcurrency = internalconfig.RecommendedMaxChatGPTWebManualReloginConcurrency

type APIManagement = internalconfig.APIManagement

type GeminiKey = internalconfig.GeminiKey
type GeminiModel = internalconfig.GeminiModel
type CodexKey = internalconfig.CodexKey
type MetaKey = internalconfig.MetaKey
type DisableImageGenerationMode = internalconfig.DisableImageGenerationMode

const (
	DisableImageGenerationOff         = internalconfig.DisableImageGenerationOff
	DisableImageGenerationAll         = internalconfig.DisableImageGenerationAll
	DisableImageGenerationChat        = internalconfig.DisableImageGenerationChat
	DisableImageGenerationPassthrough = internalconfig.DisableImageGenerationPassthrough
)

type XAIKey = internalconfig.XAIKey
type CodexModel = internalconfig.CodexModel
type CodexCustomModel = internalconfig.CodexCustomModel
type ClaudeKey = internalconfig.ClaudeKey
type ClaudeModel = internalconfig.ClaudeModel
type VertexCompatKey = internalconfig.VertexCompatKey
type VertexCompatModel = internalconfig.VertexCompatModel
type OpenAICompatibility = internalconfig.OpenAICompatibility
type OpenAICompatibilityAPIKey = internalconfig.OpenAICompatibilityAPIKey
type OpenAICompatibilityModel = internalconfig.OpenAICompatibilityModel

type TLS = internalconfig.TLSConfig

const (
	DefaultPanelGitHubRepository                 = internalconfig.DefaultPanelGitHubRepository
	ChatGPTWebResizeFilterCatmullRom             = internalconfig.ChatGPTWebResizeFilterCatmullRom
	ChatGPTWebResizeFilterApproxBiLinear         = internalconfig.ChatGPTWebResizeFilterApproxBiLinear
	DefaultChatGPTWebResizeFilter                = internalconfig.DefaultChatGPTWebResizeFilter
	ChatGPTWebRemoteImageDownloadDirect          = internalconfig.ChatGPTWebRemoteImageDownloadDirect
	ChatGPTWebRemoteImageDownloadCredentialProxy = internalconfig.ChatGPTWebRemoteImageDownloadCredentialProxy
	DefaultChatGPTWebRemoteImageDownloadMode     = internalconfig.DefaultChatGPTWebRemoteImageDownloadMode
	DefaultChatGPTWebMaxImageResponseMegabytes   = internalconfig.DefaultChatGPTWebMaxImageResponseMegabytes
	MinChatGPTWebMaxImageResponseMegabytes       = internalconfig.MinChatGPTWebMaxImageResponseMegabytes
	MaxChatGPTWebMaxImageResponseMegabytes       = internalconfig.MaxChatGPTWebMaxImageResponseMegabytes
	DefaultChatGPTWebMaxN                        = internalconfig.DefaultChatGPTWebMaxN
	DefaultChatGPTWebImageMaxInFlight            = internalconfig.DefaultChatGPTWebImageMaxInFlight
	MinChatGPTWebImageMaxInFlight                = internalconfig.MinChatGPTWebImageMaxInFlight
	RecommendedMaxChatGPTWebImageMaxInFlight     = internalconfig.RecommendedMaxChatGPTWebImageMaxInFlight
	// Deprecated: this advisory alias is not a validation limit. Use RecommendedMaxChatGPTWebImageMaxInFlight.
	MaxChatGPTWebImageMaxInFlight                   = internalconfig.MaxChatGPTWebImageMaxInFlight
	DefaultChatGPTWebImageAdmissionQueueSize        = internalconfig.DefaultChatGPTWebImageAdmissionQueueSize
	MinChatGPTWebImageAdmissionQueueSize            = internalconfig.MinChatGPTWebImageAdmissionQueueSize
	RecommendedMaxChatGPTWebImageAdmissionQueueSize = internalconfig.RecommendedMaxChatGPTWebImageAdmissionQueueSize
	// Deprecated: this advisory alias is not a validation limit. Use RecommendedMaxChatGPTWebImageAdmissionQueueSize.
	MaxChatGPTWebImageAdmissionQueueSize         = internalconfig.MaxChatGPTWebImageAdmissionQueueSize
	DefaultChatGPTWebImageAdmissionWaitMS        = internalconfig.DefaultChatGPTWebImageAdmissionWaitMS
	MinChatGPTWebImageAdmissionWaitMS            = internalconfig.MinChatGPTWebImageAdmissionWaitMS
	RecommendedMaxChatGPTWebImageAdmissionWaitMS = internalconfig.RecommendedMaxChatGPTWebImageAdmissionWaitMS
	// Deprecated: this advisory alias is not a validation limit. Use RecommendedMaxChatGPTWebImageAdmissionWaitMS.
	MaxChatGPTWebImageAdmissionWaitMS          = internalconfig.MaxChatGPTWebImageAdmissionWaitMS
	DefaultChatGPTWebImageMaxFinalizers        = internalconfig.DefaultChatGPTWebImageMaxFinalizers
	MinChatGPTWebImageMaxFinalizers            = internalconfig.MinChatGPTWebImageMaxFinalizers
	RecommendedMaxChatGPTWebImageMaxFinalizers = internalconfig.RecommendedMaxChatGPTWebImageMaxFinalizers
	// Deprecated: this advisory alias is not a validation limit. Use RecommendedMaxChatGPTWebImageMaxFinalizers.
	MaxChatGPTWebImageMaxFinalizers                  = internalconfig.MaxChatGPTWebImageMaxFinalizers
	DefaultChatGPTWebImageCompletionReserveMB        = internalconfig.DefaultChatGPTWebImageCompletionReserveMB
	MinChatGPTWebImageCompletionReserveMB            = internalconfig.MinChatGPTWebImageCompletionReserveMB
	RecommendedMaxChatGPTWebImageCompletionReserveMB = internalconfig.RecommendedMaxChatGPTWebImageCompletionReserveMB
	// Deprecated: this advisory alias is not a validation limit. Use RecommendedMaxChatGPTWebImageCompletionReserveMB.
	MaxChatGPTWebImageCompletionReserveMB         = internalconfig.MaxChatGPTWebImageCompletionReserveMB
	DefaultChatGPTWebImageMemoryCapacityMB        = internalconfig.DefaultChatGPTWebImageMemoryCapacityMB
	MinChatGPTWebImageMemoryCapacityMB            = internalconfig.MinChatGPTWebImageMemoryCapacityMB
	RecommendedMinChatGPTWebImageMemoryCapacityMB = internalconfig.RecommendedMinChatGPTWebImageMemoryCapacityMB
	RecommendedMaxChatGPTWebImageMemoryCapacityMB = internalconfig.RecommendedMaxChatGPTWebImageMemoryCapacityMB
	// Deprecated: this advisory alias is not a validation limit. Use RecommendedMaxChatGPTWebImageMemoryCapacityMB.
	MaxChatGPTWebImageMemoryCapacityMB       = internalconfig.MaxChatGPTWebImageMemoryCapacityMB
	DefaultChatGPTWebNAggregationConcurrency = internalconfig.DefaultChatGPTWebNAggregationConcurrency
	DefaultChatGPTWebNAggregationMaxRetries  = internalconfig.DefaultChatGPTWebNAggregationMaxRetries
	MinChatGPTWebMaxN                        = internalconfig.MinChatGPTWebMaxN
	MaxChatGPTWebMaxN                        = internalconfig.MaxChatGPTWebMaxN
)

const (
	DefaultChatGPTWebImagePollConcurrency        = internalconfig.DefaultChatGPTWebImagePollConcurrency
	MinChatGPTWebImagePollConcurrency            = internalconfig.MinChatGPTWebImagePollConcurrency
	RecommendedMaxChatGPTWebImagePollConcurrency = internalconfig.RecommendedMaxChatGPTWebImagePollConcurrency
	// Deprecated: this advisory alias is not a validation limit. Use RecommendedMaxChatGPTWebImagePollConcurrency.
	MaxChatGPTWebImagePollConcurrency                       = internalconfig.MaxChatGPTWebImagePollConcurrency
	DefaultChatGPTWebImagePollStallBreakerEnabled           = internalconfig.DefaultChatGPTWebImagePollStallBreakerEnabled
	DefaultChatGPTWebImagePollStallSeconds                  = internalconfig.DefaultChatGPTWebImagePollStallSeconds
	MinChatGPTWebImagePollStallSeconds                      = internalconfig.MinChatGPTWebImagePollStallSeconds
	MaxChatGPTWebImagePollStallSeconds                      = internalconfig.MaxChatGPTWebImagePollStallSeconds
	DefaultChatGPTWebImageMemoryFinalizerConcurrency        = internalconfig.DefaultChatGPTWebImageMemoryFinalizerConcurrency
	MinChatGPTWebImageMemoryFinalizerConcurrency            = internalconfig.MinChatGPTWebImageMemoryFinalizerConcurrency
	RecommendedMaxChatGPTWebImageMemoryFinalizerConcurrency = internalconfig.RecommendedMaxChatGPTWebImageMemoryFinalizerConcurrency
	// Deprecated: this advisory alias is not a validation limit. Use RecommendedMaxChatGPTWebImageMemoryFinalizerConcurrency.
	MaxChatGPTWebImageMemoryFinalizerConcurrency = internalconfig.MaxChatGPTWebImageMemoryFinalizerConcurrency
)

// DefaultCodexImageModels returns the built-in native image model catalog.
func DefaultCodexImageModels() []string { return internalconfig.DefaultCodexImageModels() }

// DefaultObservability returns the disk policies used for omitted YAML settings.
func DefaultObservability() ObservabilitySettings { return internalconfig.DefaultObservability() }

func LoadConfig(configFile string) (*Config, error) { return internalconfig.LoadConfig(configFile) }

func LoadConfigOptional(configFile string, optional bool) (*Config, error) {
	return internalconfig.LoadConfigOptional(configFile, optional)
}

func Clone(input *Config) (*Config, error) { return internalconfig.Clone(input) }

func SaveConfigPreserveComments(configFile string, cfg *Config) error {
	return internalconfig.SaveConfigPreserveComments(configFile, cfg)
}

func SaveConfigPreserveCommentsUpdateNestedScalar(configFile string, path []string, value string) error {
	return internalconfig.SaveConfigPreserveCommentsUpdateNestedScalar(configFile, path, value)
}

func NormalizeCommentIndentation(data []byte) []byte {
	return internalconfig.NormalizeCommentIndentation(data)
}

func NormalizeRequestBodyRelease(in RequestBodyReleaseConfig) RequestBodyReleaseConfig {
	return internalconfig.NormalizeRequestBodyRelease(in)
}

// ProxyRegionConfig holds manual timezone and language for a proxy route.
type ProxyRegionConfig = internalconfig.ProxyRegionConfig
