package config

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"syscall"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
	log "github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

// LoadConfig reads a YAML configuration file from the given path,
// unmarshals it into a Config struct, applies environment variable overrides,
// and returns it.
//
// Parameters:
//   - configFile: The path to the YAML configuration file
//
// Returns:
//   - *Config: The loaded configuration
//   - error: An error if the configuration could not be loaded
func LoadConfig(configFile string) (*Config, error) {
	return LoadConfigOptional(configFile, false)
}

// LoadConfigOptional reads YAML from configFile.
// If optional is true and the file is missing, it returns an empty Config.
// If optional is true and the file is empty or invalid, it returns an empty Config.
func LoadConfigOptional(configFile string, optional bool) (*Config, error) {
	// Read the entire configuration file into memory.
	data, err := ReadConfigFile(configFile)
	if err != nil {
		if optional {
			if os.IsNotExist(err) || errors.Is(err, syscall.EISDIR) {
				// Missing and optional: return empty config (cloud deploy standby).
				return &Config{}, nil
			}
		}
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	return parseConfigSource(data, configFile, optional)
}

// ParseConfigSnapshot reads a previous on-disk version without writing a
// hashed management key back to a file that is about to be compared.
func ParseConfigSnapshot(data []byte) (*Config, error) {
	return parseConfigSource(data, "", true)
}

// ParseConfigBytes applies the same defaults and validation as LoadConfig
// without writing a hashed secret or applying optional cloud fallbacks.
func ParseConfigBytes(data []byte) (*Config, error) {
	return parseConfigSource(data, "", false)
}

// SourceETag includes comments, aliases and fields absent from Config.
func SourceETag(data []byte) string {
	return fmt.Sprintf(`"%x"`, sha256.Sum256(data))
}

func parseConfigSource(data []byte, configFile string, optional bool) (*Config, error) {
	// In cloud deploy mode (optional=true), if file is empty or contains only whitespace, return empty config.
	if optional && len(data) == 0 {
		if data == nil {
			return &Config{}, nil
		}
		return &Config{SourceETag: SourceETag(data)}, nil
	}

	docs, streamErr := decodeConfigStream(data)
	return parseDecodedConfig(docs, streamErr, SourceETag(data), configFile, optional)
}

func parseDecodedConfig(docs configStream, streamErr error, tag, configFile string, optional bool) (*Config, error) {
	if streamErr != nil && docs.count > 0 {
		return nil, streamErr
	}
	data := docs.head
	var err error
	var cfg Config
	cfg.SourceETag = tag
	// Set defaults before unmarshal so that absent keys keep defaults.
	cfg.Host = "" // Default empty: binds to all interfaces (IPv4 + IPv6)
	cfg.LoggingToFile = false
	cfg.LogsMaxTotalSizeMB = 0
	cfg.LogsRetentionDays = 0
	cfg.ErrorLogsMaxFiles = 10
	cfg.UsageStatisticsEnabled = false
	cfg.DisableCooling = false
	cfg.Pprof.Enable = false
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
	cfg.Images.CodexModel = "gpt-5.4"
	cfg.Images.ImageModel = "gpt-image-2"
	cfg.Images.ChatGPTWeb.UpstreamModel = DefaultChatGPTWebImageUpstreamModel
	cfg.Images.Native.Generations.Models = defaultNativeImageModels()
	cfg.Images.Native.Generations.UnsupportedModelStatusCode = http.StatusBadRequest
	cfg.Images.Native.Generations.UnsupportedModelMessage = "Native image generation is not enabled for model {model}"
	cfg.Images.Native.Edits.Models = defaultNativeImageModels()
	cfg.Images.Native.Edits.UnsupportedModelStatusCode = http.StatusBadRequest
	cfg.Images.Native.Edits.UnsupportedModelMessage = "Native image edit is not enabled for model {model}"
	cfg.CodexFingerprint.DefaultMode = DefaultCodexFingerprintMode
	cfg.CodexFingerprint.SessionIdentityPoolSize = DefaultCodexSessionIdentityPoolSize
	cfg.XAI.SessionIdentityPoolSize = DefaultXAISessionIdentityPoolSize
	defaultImagesNAggregation := false
	cfg.Images.EnableNAggregation = &defaultImagesNAggregation
	cfg.Images.UnsupportedStatusCode = http.StatusBadRequest
	if errAggregation := validateWebImageAggregationYAML(data); errAggregation != nil {
		return nil, errAggregation
	}
	if lifecycleErr := validateChatGPTWebLifecycleOptionsYAML(data); lifecycleErr != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", lifecycleErr)
	}
	if errTiers := validateCodexServiceTiersYAML(data); errTiers != nil {
		return nil, errTiers
	}
	if errWeight := validateCredentialWeightYAML(data); errWeight != nil {
		return nil, errWeight
	}
	if errRetry := validateCredentialRequestRetryYAML(data); errRetry != nil {
		return nil, errRetry
	}
	if errRules := validateRequestScopedErrorsYAML(data); errRules != nil {
		return nil, errRules
	}
	if errModels := validateModelCatalogFieldsYAML(data); errModels != nil {
		return nil, errModels
	}
	if errOptions := validateCodexKeyOptionsYAML(data); errOptions != nil {
		return nil, errOptions
	}
	if errLive := validateCodexLiveEnabledYAML(data); errLive != nil {
		return nil, errLive
	}
	if errPolicies := validateRequestPolicyBooleansYAML(data); errPolicies != nil {
		return nil, errPolicies
	}
	if errMedia := validateCodexLiveMediaYAML(data); errMedia != nil {
		return nil, errMedia
	}
	if docs.count != 0 {
		if errPolicy := validateLogPolicyYAML(docs.first.Content[0]); errPolicy != nil {
			return nil, errPolicy
		}
		if errMemory := validateUsageMemoryYAML(docs.first.Content[0]); errMemory != nil {
			return nil, errMemory
		}
		// A typed []string silently coerces YAML booleans and drops null
		// items. Keep the field API and the loaded preferences consistent.
		if columns := effectiveConfigValue(docs.first.Content[0], "management-ui", "usage-detail-columns"); columns != nil {
			if columns.Kind != yaml.SequenceNode {
				return nil, fmt.Errorf("management-ui.usage-detail-columns must be a list of strings")
			}
			for i, item := range columns.Content {
				item = yamlAliasTarget(item)
				if item == nil || item.Kind != yaml.ScalarNode || item.ShortTag() != "!!str" {
					return nil, fmt.Errorf("management-ui.usage-detail-columns[%d] must be a string", i)
				}
			}
		}
		err = docs.first.Decode(&cfg)
		// YAML decodes null into a nil slice. Only an absent key may use
		// the deployment default, including when a merge supplies the key.
		if proxies := effectiveConfigValue(docs.first.Content[0], "trusted-proxies"); proxies != nil && proxies.ShortTag() == "!!null" {
			cfg.TrustedProxies = TrustedProxyList{}
		}
	} else {
		// Preserve existing field-specific errors and optional startup behavior
		// for a malformed first document.
		err = yaml.Unmarshal(data, &cfg)
	}
	if err != nil {
		if optional {
			if bytes.Contains(data, []byte("service-tier-policy")) || bytes.Contains(data, []byte("service-tier-models")) {
				return nil, fmt.Errorf("failed to parse config with service tier policies: %w", err)
			}
			if accountInfoErr := validateChatGPTWebAccountInfoYAML(data); accountInfoErr != nil {
				return nil, fmt.Errorf("failed to parse config file: %w", accountInfoErr)
			}
			if sentinelErr := validateChatGPTWebSentinelYAML(data); sentinelErr != nil {
				return nil, fmt.Errorf("failed to parse config file: %w", sentinelErr)
			}
			var solverEnvelope struct {
				Solver yaml.Node `yaml:"sentinel-solver"`
			}
			if yaml.Unmarshal(data, &solverEnvelope) == nil && solverEnvelope.Solver.Kind != 0 {
				var solver sentinelconfig.Server
				if solverErr := solverEnvelope.Solver.Decode(&solver); solverErr != nil {
					return nil, fmt.Errorf("failed to parse sentinel-solver: %w", solverErr)
				}
			}
			// In cloud deploy mode, if YAML parsing fails, return empty config instead of error.
			return &Config{}, nil
		}
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}
	if streamErr != nil {
		return nil, streamErr
	}
	warnDeprecatedAmpConfig(data)
	warnDeprecatedGeminiCLIConfig(data)

	// NOTE: Startup legacy key migration is intentionally disabled.
	// Reason: avoid mutating config.yaml during server startup.
	// Re-enable the block below if automatic startup migration is needed again.
	// var legacy legacyConfigData
	// if errLegacy := yaml.Unmarshal(data, &legacy); errLegacy == nil {
	// 	if cfg.migrateLegacyGeminiKeys(legacy.LegacyGeminiKeys) {
	// 		cfg.legacyMigrationPending = true
	// 	}
	// 	if cfg.migrateLegacyOpenAICompatibilityKeys(legacy.OpenAICompat) {
	// 		cfg.legacyMigrationPending = true
	// 	}
	// }

	if errNetwork := cfg.ValidateNetwork(); errNetwork != nil {
		return nil, errNetwork
	}
	if errWeight := cfg.ValidateCredentialWeights(); errWeight != nil {
		return nil, errWeight
	}
	if errRetry := cfg.ValidateCredentialRequestRetries(); errRetry != nil {
		return nil, errRetry
	}
	if errRules := cfg.ValidateRequestScopedErrorRules(); errRules != nil {
		return nil, errRules
	}
	if errCooldown := cfg.ValidateCooldownPolicy(); errCooldown != nil {
		return nil, errCooldown
	}
	if errAdmission := cfg.ValidateAdmission(); errAdmission != nil {
		return nil, errAdmission
	}
	if _, errBootstrap := cfg.Codex.StreamBootstrapDuration(); errBootstrap != nil {
		return nil, errBootstrap
	}
	if _, _, errCache := cfg.Client.Codex.WebSearchResultCache.Policy(); errCache != nil {
		return nil, errCache
	}
	if errTiers := cfg.ValidateCodexServiceTiers(); errTiers != nil {
		return nil, errTiers
	}
	if errQuota := cfg.ValidateCodexQuotaAutoDisable(); errQuota != nil {
		return nil, errQuota
	}
	if errBase := cfg.ValidateCodexBaseURL(); errBase != nil {
		return nil, errBase
	}
	if errState := cfg.ValidateCodexStateOverride(); errState != nil {
		return nil, errState
	}
	if errTime := cfg.ValidateTimeContext(); errTime != nil {
		return nil, errTime
	}
	if errIP := cfg.ValidateProxyIP(); errIP != nil {
		return nil, errIP
	}
	if errGuard := cfg.ValidateCodexResponseGuard(); errGuard != nil {
		return nil, errGuard
	}
	if errRewrite := cfg.ValidateResponseModelRewrite(); errRewrite != nil {
		return nil, errRewrite
	}
	if errModels := cfg.ValidateModelContextLengths(); errModels != nil {
		return nil, errModels
	}
	if err := cfg.Models.Validate(); err != nil {
		return nil, err
	}
	if errThinking := cfg.ValidateModelThinking(); errThinking != nil {
		return nil, errThinking
	}
	if errModalities := cfg.ValidateModelInputModalities(); errModalities != nil {
		return nil, errModalities
	}
	cfg.RemoteManagement.PanelGitHubRepository = strings.TrimSpace(cfg.RemoteManagement.PanelGitHubRepository)
	if cfg.RemoteManagement.PanelGitHubRepository == "" {
		cfg.RemoteManagement.PanelGitHubRepository = DefaultPanelGitHubRepository
	}
	accessPath, errAccessPath := NormalizeManagementAccessPath(cfg.RemoteManagement.AccessPath)
	if errAccessPath != nil {
		return nil, fmt.Errorf("invalid remote-management.access-path: %w", errAccessPath)
	}
	cfg.RemoteManagement.AccessPath = accessPath
	if cfg.Codex.TurnStatePolicy, err = NormalizeCodexTurnStatePolicy(cfg.Codex.TurnStatePolicy); err != nil {
		return nil, err
	}
	if cfg.Codex.UpstreamRequestCompression, err = NormalizeCodexRequestCompression(cfg.Codex.UpstreamRequestCompression); err != nil {
		return nil, err
	}
	if cfg.CodexFingerprint.DefaultMode, err = NormalizeCodexFingerprintMode(cfg.CodexFingerprint.DefaultMode); err != nil {
		return nil, err
	}
	if cfg.CodexFingerprint.SessionIdentityPoolSize < 1 || cfg.CodexFingerprint.SessionIdentityPoolSize > MaxCodexSessionIdentityPoolSize {
		return nil, fmt.Errorf("codex-fingerprint.session-identity-pool-size must be between 1 and %d", MaxCodexSessionIdentityPoolSize)
	}
	if err = cfg.XAI.Validate(); err != nil {
		return nil, err
	}
	if err = cfg.ValidateMetaKeys(); err != nil {
		return nil, err
	}
	if err = cfg.ValidateXAIKeys(); err != nil {
		return nil, err
	}

	cfg.Images.CodexModel = strings.TrimSpace(cfg.Images.CodexModel)
	if cfg.Images.CodexModel == "" {
		cfg.Images.CodexModel = "gpt-5.4"
	}
	cfg.Images.ImageModel = strings.TrimSpace(cfg.Images.ImageModel)
	if cfg.Images.ImageModel == "" {
		cfg.Images.ImageModel = "gpt-image-2"
	}
	cfg.Images.ImageModels = normalizeImageModelIDs(cfg.Images.ImageModels)
	cfg.Images.ChatGPTWeb.ImageModels = normalizeImageModelIDs(cfg.Images.ChatGPTWeb.ImageModels)
	if cfg.Images.ChatGPTWeb.ModelOutputFormats, err = cfg.Images.NormalizedChatGPTWebModelOutputFormats(); err != nil {
		return nil, err
	}
	if err = cfg.ChatGPTWeb.ImageUsage.ValidateModelProfiles(cfg.Images); err != nil {
		return nil, err
	}
	cfg.ChatGPTWeb.ImageUsage.ModelProfiles = cfg.ChatGPTWeb.ImageUsage.ResolvedModelProfiles()
	cfg.ChatGPTWeb.ImageUsage.EstimationProfile = cfg.ChatGPTWeb.ImageUsage.ResolvedEstimationProfile()
	cfg.Images.ChatGPTWeb.UpstreamModel = cfg.Images.ChatGPTWeb.ResolvedUpstreamModel()
	if err = cfg.Images.ValidateRequestTimeouts(); err != nil {
		return nil, err
	}
	if err = cfg.Images.ChatGPTWeb.Validate(); err != nil {
		return nil, err
	}
	if cfg.Images.EnableNAggregation == nil {
		enableNAggregation := false
		cfg.Images.EnableNAggregation = &enableNAggregation
	}
	if cfg.Images.EnableStreamFlush == nil {
		enableStreamFlush := true
		cfg.Images.EnableStreamFlush = &enableStreamFlush
	}
	if cfg.Images.UnsupportedStatusCode < http.StatusBadRequest || cfg.Images.UnsupportedStatusCode > 599 {
		cfg.Images.UnsupportedStatusCode = http.StatusBadRequest
	}
	normalizeNativeImageEndpointConfig(&cfg.Images.Native.Generations, "Native image generation is not enabled for model {model}")
	normalizeNativeImageEndpointConfig(&cfg.Images.Native.Edits, "Native image edit is not enabled for model {model}")
	if cfg.Streaming.StreamFlushIntervalMS < 0 {
		cfg.Streaming.StreamFlushIntervalMS = 0
	}
	if cfg.Streaming.StreamFlushMinBytes < 0 {
		cfg.Streaming.StreamFlushMinBytes = 0
	}
	if cfg.Images.StreamFlushIntervalMS < 0 {
		cfg.Images.StreamFlushIntervalMS = 0
	}
	if cfg.Images.StreamFlushMinBytes < 0 {
		cfg.Images.StreamFlushMinBytes = 0
	}

	cfg.Pprof.Addr = strings.TrimSpace(cfg.Pprof.Addr)
	if cfg.Pprof.Addr == "" {
		cfg.Pprof.Addr = DefaultPprofAddr
	}

	if errLogPolicy := cfg.ValidateLogPolicy(); errLogPolicy != nil {
		return nil, errLogPolicy
	}
	if cfg.LogsMaxTotalSizeMB < 0 {
		cfg.LogsMaxTotalSizeMB = 0
	}
	if cfg.LogsRetentionDays < 0 {
		cfg.LogsRetentionDays = 0
	}

	if cfg.ErrorLogsMaxFiles < 0 {
		cfg.ErrorLogsMaxFiles = 10
	}
	switch cfg.UsageCorrelationIDMode = strings.ToLower(strings.TrimSpace(cfg.UsageCorrelationIDMode)); cfg.UsageCorrelationIDMode {
	case "":
		cfg.UsageCorrelationIDMode = "masked"
	case "masked", "raw", "off":
	default:
		return nil, fmt.Errorf("usage-correlation-id-mode must be masked, raw or off")
	}
	if cfg.UsageStatisticsPersistIntervalSeconds < 0 {
		cfg.UsageStatisticsPersistIntervalSeconds = 0
	}
	if cfg.UsageStatisticsDetailRetentionDays < 0 {
		cfg.UsageStatisticsDetailRetentionDays = 0
	}
	if cfg.UsageStatisticsMaxStorageMB < 0 {
		cfg.UsageStatisticsMaxStorageMB = 0
	}

	if err = cfg.ManagementUI.validateDetailColumns(); err != nil {
		return nil, err
	}
	if cfg.UsagePricing, err = NormalizeUsagePricing(cfg.UsagePricing); err != nil {
		if optional {
			return &Config{}, nil
		}
		return nil, err
	}
	cfg.ChatGPTWeb.UsageCache.Path = strings.TrimSpace(cfg.ChatGPTWeb.UsageCache.Path)
	cfg.ChatGPTWeb.ImageUsage.AutoOutputQuality = strings.ToLower(strings.TrimSpace(cfg.ChatGPTWeb.ImageUsage.AutoOutputQuality))
	cfg.ChatGPTWeb.LoginProxy.URLTemplate = strings.TrimSpace(cfg.ChatGPTWeb.LoginProxy.URLTemplate)
	cfg.ChatGPTWeb.LoginProxy.PlaceholderCharset = strings.TrimSpace(cfg.ChatGPTWeb.LoginProxy.PlaceholderCharset)
	if err = cfg.ChatGPTWeb.Validate(); err != nil {
		return nil, err
	}
	if err = cfg.ValidateSentinelSolver(); err != nil {
		return nil, err
	}

	if cfg.MaxRetryCredentials < 0 {
		cfg.MaxRetryCredentials = 0
	}
	if err = cfg.NormalizeRouting(); err != nil {
		if optional {
			return &Config{}, nil
		}
		return nil, err
	}
	if err = cfg.NormalizeProxyConfiguration(); err != nil {
		if optional {
			return &Config{}, nil
		}
		return nil, err
	}
	cfg.NoCooldownStatusCodes = NormalizeStatusCodes(cfg.NoCooldownStatusCodes)
	cfg.FixedErrorCooldowns = NormalizeFixedErrorCooldowns(cfg.FixedErrorCooldowns)
	if cfg.ErrorResponseRewrites, err = NormalizeErrorResponseRewrites(cfg.ErrorResponseRewrites); err != nil {
		if optional {
			return &Config{}, nil
		}
		return nil, err
	}
	cfg.NonRetryableErrors = NormalizeNonRetryableErrorRules(cfg.NonRetryableErrors)
	cfg.AuthModelExclusions = NormalizeAuthModelExclusionRules(cfg.AuthModelExclusions)
	if err = cfg.NormalizeDisabledImageGenerationTool(); err != nil {
		if optional {
			return &Config{}, nil
		}
		return nil, err
	}
	cfg.RequestBodyRelease = NormalizeRequestBodyRelease(cfg.RequestBodyRelease)
	cfg.NormalizeRequestBodyAudit()
	cfg.APIKeyGroups, err = NormalizeAPIKeyGroups(cfg.APIKeyGroups, cfg.APIKeys)
	if err != nil {
		return nil, err
	}

	// Sanitize Gemini API key configuration and migrate legacy entries.
	cfg.SanitizeGeminiKeys()

	// Sanitize native Interactions API key configuration.
	cfg.SanitizeInteractionsKeys()

	// Sanitize Vertex-compatible API keys.
	cfg.SanitizeVertexCompatKeys()

	// Sanitize Codex keys: drop entries without base-url
	cfg.SanitizeCodexKeys()
	cfg.SanitizeXAIKeys()
	cfg.SanitizeMetaKeys()

	// Sanitize Codex header defaults.
	cfg.SanitizeCodexHeaderDefaults()

	// Sanitize Codex custom OAuth models.
	cfg.SanitizeCodexCustomModels()

	// Sanitize Claude header defaults.
	cfg.SanitizeClaudeHeaderDefaults()

	// Sanitize Claude key headers
	cfg.SanitizeClaudeKeys()

	// Sanitize OpenAI compatibility providers: drop entries without base-url
	cfg.SanitizeOpenAICompatibility()

	// Normalize OAuth provider model exclusion map.
	cfg.OAuthExcludedModels = NormalizeOAuthExcludedModels(cfg.OAuthExcludedModels)

	// Normalize global OAuth model name aliases.
	cfg.SanitizeOAuthModelAlias()
	cfg.SanitizeOAuthSettings()

	// Validate raw payload rules and drop invalid entries.
	if errReplace := cfg.validatePayloadReplacements(); errReplace != nil {
		return nil, errReplace
	}
	cfg.SanitizePayloadRules()

	// NOTE: Legacy migration persistence is intentionally disabled together with
	// startup legacy migration to keep startup read-only for config.yaml.
	// Re-enable the block below if automatic startup migration is needed again.
	// if cfg.legacyMigrationPending {
	// 	fmt.Println("Detected legacy configuration keys, attempting to persist the normalized config...")
	// 	if !optional && configFile != "" {
	// 		if err := SaveConfigPreserveComments(configFile, &cfg); err != nil {
	// 			return nil, fmt.Errorf("failed to persist migrated legacy config: %w", err)
	// 		}
	// 		fmt.Println("Legacy configuration normalized and persisted.")
	// 	} else {
	// 		fmt.Println("Legacy configuration normalized in memory; persistence skipped.")
	// 	}
	// }

	// Return the populated configuration struct.
	if errManaged := cfg.ValidateAPICredentials(); errManaged != nil {
		return nil, errManaged
	}
	// Hash remote management key if plaintext is detected (nested)
	// We consider a value to be already hashed if it looks like a bcrypt hash ($2a$, $2b$, or $2y$ prefix).
	if cfg.RemoteManagement.SecretKey != "" && !looksLikeBcrypt(cfg.RemoteManagement.SecretKey) {
		hashed, errHash := hashSecret(cfg.RemoteManagement.SecretKey)
		if errHash != nil {
			return nil, fmt.Errorf("failed to hash remote management key: %w", errHash)
		}
		cfg.RemoteManagement.SecretKey = hashed

		// Persist the hashed value back to the config file to avoid re-hashing on next startup.
		// Preserve YAML comments and ordering; update only the nested key.
		if configFile != "" {
			errSave := saveConfigNestedScalar(configFile, []string{"remote-management", "secret-key"}, hashed, &cfg.SourceETag)
			switch {
			case errSave == nil:
				cfg.migrationSourceETag = cfg.SourceETag
			case errors.Is(errSave, os.ErrPermission), errors.Is(errSave, syscall.EROFS):
				// Read-only deployments may still use the in-memory hash.
				log.Warn("cannot persist the management key hash on a read-only configuration; pre-hash remote-management.secret-key")
			default:
				return nil, fmt.Errorf("failed to persist hashed management key: %w", errSave)
			}
		}
	}

	cfg.IndexAPICredentials()
	return &cfg, nil
}

// UsageStatisticsPersistence reports whether automatic Usage snapshot restore
// and writes are enabled. An omitted setting preserves the legacy enabled behavior.
func (cfg *Config) UsageStatisticsPersistence() bool {
	return cfg == nil || cfg.UsageStatisticsPersistenceEnabled == nil || *cfg.UsageStatisticsPersistenceEnabled
}
