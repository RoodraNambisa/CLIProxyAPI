package config

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// ClaudeHeaderDefaults configures default header values injected into Claude API requests.
// In legacy mode, UserAgent/PackageVersion/RuntimeVersion/Timeout act as fallbacks when
// the client omits them, while OS/Arch remain runtime-derived. When stabilized device
// profiles are enabled, OS/Arch become the pinned platform baseline, while
// UserAgent/PackageVersion/RuntimeVersion seed the upgradeable software fingerprint.
type ClaudeHeaderDefaults struct {
	MinNativeVersion       string `yaml:"min-native-version,omitempty" json:"min-native-version,omitempty"`
	UserAgent              string `yaml:"user-agent" json:"user-agent"`
	PackageVersion         string `yaml:"package-version" json:"package-version"`
	RuntimeVersion         string `yaml:"runtime-version" json:"runtime-version"`
	OS                     string `yaml:"os" json:"os"`
	Arch                   string `yaml:"arch" json:"arch"`
	Timeout                string `yaml:"timeout" json:"timeout"`
	StabilizeDeviceProfile *bool  `yaml:"stabilize-device-profile,omitempty" json:"stabilize-device-profile,omitempty"`
}

// CloakConfig configures request cloaking for non-Claude-Code clients.
// Cloaking disguises API requests to appear as originating from the official Claude Code CLI.
type CloakConfig struct {
	// Mode controls cloaking behavior: "auto" (default), "always", or "never".
	// - "auto": cloak only when client is not Claude Code (based on User-Agent)
	// - "always": always apply cloaking regardless of client
	// - "never": never apply cloaking
	Mode string `yaml:"mode,omitempty" json:"mode,omitempty"`

	// StrictMode controls how system prompts are handled when cloaking.
	// - false (default): prepend Claude Code prompt to user system messages
	// - true: strip all user system messages, keep only Claude Code prompt
	StrictMode bool `yaml:"strict-mode,omitempty" json:"strict-mode,omitempty"`

	// SensitiveWords is a list of words to obfuscate with zero-width characters.
	// This can help bypass certain content filters.
	SensitiveWords []string `yaml:"sensitive-words,omitempty" json:"sensitive-words,omitempty"`

	// CacheUserID controls whether Claude user_id values are cached per API key.
	// When false, a fresh random user_id is generated for every request.
	CacheUserID *bool `yaml:"cache-user-id,omitempty" json:"cache-user-id,omitempty"`
}

// ClaudeKey represents the configuration for a Claude API key,
// including the API key itself and an optional base URL for the API endpoint.
type ClaudeKey struct {
	APIManagement       `yaml:",inline"`
	Disabled            bool                     `yaml:"disabled,omitempty" json:"disabled,omitempty"`
	RequestScopedErrors []RequestScopedErrorRule `yaml:"request-scoped-errors,omitempty" json:"request-scoped-errors,omitempty"`
	// RequestRetry overrides additional credential retry rounds. Nil inherits;
	// negative values act as zero. Values above MaxCredentialRequestRetry are invalid.
	RequestRetry *int `yaml:"request-retry,omitempty" json:"request-retry,omitempty"`
	// Weight is optional; only weighted-round-robin uses it. Missing means one.
	Weight *int `yaml:"weight,omitempty" json:"weight,omitempty"`
	// APIKey is the authentication key for accessing Claude API services.
	APIKey string `yaml:"api-key" json:"api-key"`

	// Priority controls selection preference when multiple credentials match.
	// Higher values are preferred; defaults to 0.
	Priority int `yaml:"priority,omitempty" json:"priority,omitempty"`

	// Prefix optionally namespaces models for this credential (e.g., "teamA/claude-sonnet-4").
	Prefix string `yaml:"prefix,omitempty" json:"prefix,omitempty"`

	// BaseURL is the base URL for the Claude API endpoint.
	// If empty, the default Claude API URL will be used.
	BaseURL string `yaml:"base-url" json:"base-url"`

	// ProxyURL overrides the global proxy setting for this API key if provided.
	ProxyURL string `yaml:"proxy-url" json:"proxy-url"`

	// Models defines upstream model names and aliases for request routing.
	Models []ClaudeModel `yaml:"models" json:"models"`

	// Headers optionally adds extra HTTP headers for requests sent with this key.
	Headers map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`

	// ExcludedModels lists model IDs that should be excluded for this provider.
	ExcludedModels []string `yaml:"excluded-models,omitempty" json:"excluded-models,omitempty"`

	// Cloak configures request cloaking for non-Claude-Code clients.
	Cloak *CloakConfig `yaml:"cloak,omitempty" json:"cloak,omitempty"`

	// ExperimentalCCHSigning enables opt-in final-body cch signing for cloaked
	// Claude /v1/messages requests. It is disabled by default so upstream seed
	// changes do not alter the proxy's legacy behavior.
	ExperimentalCCHSigning bool `yaml:"experimental-cch-signing,omitempty" json:"experimental-cch-signing,omitempty"`
}

func (k ClaudeKey) GetAPIKey() string  { return k.APIKey }
func (k ClaudeKey) GetBaseURL() string { return k.BaseURL }

// ClaudeModel describes a mapping between an alias and the actual upstream model name.
type ClaudeModel struct {
	// IsCompat preserves compatibility-only thinking blocks; false keeps native validation.
	IsCompat bool `yaml:"is-compat,omitempty" json:"is-compat,omitempty"`
	// Thinking overrides the model's declared reasoning capability; nil inherits.
	Thinking *registry.ThinkingSupport `yaml:"thinking,omitempty" json:"thinking,omitempty"`
	// MaxContextLength overrides the advertised window; zero inherits the catalog.
	MaxContextLength int `yaml:"max-context-length,omitempty" json:"max-context-length,omitempty"`
	// DisplayName is an optional catalog label; blank inherits the model label.
	DisplayName string `yaml:"display-name,omitempty" json:"display-name,omitempty"`
	// Name is the upstream model identifier used when issuing requests.
	Name string `yaml:"name" json:"name"`

	// Alias is the client-facing model name that maps to Name.
	Alias string `yaml:"alias" json:"alias"`

	// ForceMapping rewrites upstream response model fields back to Alias.
	ForceMapping bool `yaml:"force-mapping,omitempty" json:"force-mapping,omitempty"`
}

func (m ClaudeModel) GetName() string                        { return m.Name }
func (m ClaudeModel) GetIsCompat() bool                      { return m.IsCompat }
func (m ClaudeModel) GetDisplayName() string                 { return m.DisplayName }
func (m ClaudeModel) GetMaxContextLength() int               { return m.MaxContextLength }
func (m ClaudeModel) GetAlias() string                       { return m.Alias }
func (m ClaudeModel) GetForceMapping() bool                  { return m.ForceMapping }
func (m ClaudeModel) GetThinking() *registry.ThinkingSupport { return m.Thinking }

// CodexKey represents the configuration for a Codex API key,
// including the API key itself and an optional base URL for the API endpoint.
type CodexKey struct {
	ServiceTierSettings `yaml:",inline"`
	APIManagement       `yaml:",inline"`
	Disabled            bool                     `yaml:"disabled,omitempty" json:"disabled,omitempty"`
	ProxyRegion         ProxyRegionConfig        `yaml:"proxy-region,omitempty" json:"proxy-region,omitempty"`
	TimeContext         *CodexTimeContextConfig  `yaml:"time-context,omitempty" json:"time-context,omitempty"`
	RequestScopedErrors []RequestScopedErrorRule `yaml:"request-scoped-errors,omitempty" json:"request-scoped-errors,omitempty"`
	// RequestRetry overrides additional credential retry rounds. Nil inherits;
	// negative values act as zero. Values above MaxCredentialRequestRetry are invalid.
	RequestRetry *int `yaml:"request-retry,omitempty" json:"request-retry,omitempty"`
	// Weight is optional; only weighted-round-robin uses it. Missing means one.
	Weight *int `yaml:"weight,omitempty" json:"weight,omitempty"`
	// APIKey is the authentication key for accessing Codex API services.
	APIKey string `yaml:"api-key" json:"api-key"`

	// Priority controls selection preference when multiple credentials match.
	// Higher values are preferred; defaults to 0.
	Priority int `yaml:"priority,omitempty" json:"priority,omitempty"`

	// Prefix optionally namespaces models for this credential (e.g., "teamA/gpt-5-codex").
	Prefix string `yaml:"prefix,omitempty" json:"prefix,omitempty"`

	// BaseURL is the base URL for the Codex API endpoint.
	// If empty, the default Codex API URL will be used.
	BaseURL string `yaml:"base-url" json:"base-url"`

	// Websockets enables the Responses API websocket transport for this credential.
	Websockets bool `yaml:"websockets,omitempty" json:"websockets,omitempty"`

	// DisableImageGeneration limits hosted tools and standalone image endpoints for this channel.
	DisableImageGeneration *DisableImageGenerationMode `yaml:"disable-image-generation,omitempty" json:"disable-image-generation,omitempty"`

	// AlphaSearch explicitly allows this API key to serve the separate search API.
	// False keeps the credential eligible only for its existing operations.
	AlphaSearch bool `yaml:"alpha-search,omitempty" json:"alpha-search,omitempty"`

	// ProxyURL overrides the global proxy setting for this API key if provided.
	ProxyURL string `yaml:"proxy-url" json:"proxy-url"`

	// Models defines upstream model names and aliases for request routing.
	Models []CodexModel `yaml:"models" json:"models"`

	// Headers optionally adds extra HTTP headers for requests sent with this key.
	Headers map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`

	// ExcludedModels lists model IDs that should be excluded for this provider.
	ExcludedModels []string `yaml:"excluded-models,omitempty" json:"excluded-models,omitempty"`
}

func (k CodexKey) GetAPIKey() string  { return k.APIKey }
func (k CodexKey) GetBaseURL() string { return k.BaseURL }

// CodexModel describes a mapping between an alias and the actual upstream model name.
type CodexModel struct {
	// SupportConfigurationUpdate opts a compatible Responses model into ordered effort updates.
	SupportConfigurationUpdate bool `yaml:"support-configuration-update,omitempty" json:"support-configuration-update,omitempty"`
	// ImageCapabilities is used by Grok keys after the upstream model is selected.
	ImageCapabilities *XAIImageCapabilities `yaml:"image-capabilities,omitempty" json:"image-capabilities,omitempty"`
	// IsCompat preserves compatibility-only thinking blocks; false keeps native validation.
	IsCompat bool `yaml:"is-compat,omitempty" json:"is-compat,omitempty"`
	// Thinking overrides the model's declared reasoning capability; nil inherits.
	Thinking *registry.ThinkingSupport `yaml:"thinking,omitempty" json:"thinking,omitempty"`
	// MaxContextLength overrides the advertised window; zero inherits the catalog.
	MaxContextLength int `yaml:"max-context-length,omitempty" json:"max-context-length,omitempty"`
	// DisplayName is an optional catalog label; blank inherits the model label.
	DisplayName string `yaml:"display-name,omitempty" json:"display-name,omitempty"`
	// Name is the upstream model identifier used when issuing requests.
	Name string `yaml:"name" json:"name"`

	// Alias is the client-facing model name that maps to Name.
	Alias string `yaml:"alias" json:"alias"`

	// ForceMapping rewrites upstream response model fields back to Alias.
	ForceMapping bool `yaml:"force-mapping,omitempty" json:"force-mapping,omitempty"`
}

func (m CodexModel) GetName() string                                { return m.Name }
func (m CodexModel) GetSupportConfigurationUpdate() bool            { return m.SupportConfigurationUpdate }
func (m CodexModel) GetIsCompat() bool                              { return m.IsCompat }
func (m CodexModel) GetDisplayName() string                         { return m.DisplayName }
func (m CodexModel) GetMaxContextLength() int                       { return m.MaxContextLength }
func (m CodexModel) GetAlias() string                               { return m.Alias }
func (m CodexModel) GetForceMapping() bool                          { return m.ForceMapping }
func (m CodexModel) GetThinking() *registry.ThinkingSupport         { return m.Thinking }
func (m CodexModel) GetXAIImageCapabilities() *XAIImageCapabilities { return m.ImageCapabilities }

// GeminiKey represents the configuration for a Gemini API key,
// including optional overrides for upstream base URL, proxy routing, and headers.
type GeminiKey struct {
	APIManagement       `yaml:",inline"`
	Disabled            bool                     `yaml:"disabled,omitempty" json:"disabled,omitempty"`
	RequestScopedErrors []RequestScopedErrorRule `yaml:"request-scoped-errors,omitempty" json:"request-scoped-errors,omitempty"`
	// RequestRetry overrides additional credential retry rounds. Nil inherits;
	// negative values act as zero. Values above MaxCredentialRequestRetry are invalid.
	RequestRetry *int `yaml:"request-retry,omitempty" json:"request-retry,omitempty"`
	// Weight is optional; only weighted-round-robin uses it. Missing means one.
	Weight *int `yaml:"weight,omitempty" json:"weight,omitempty"`
	// APIKey is the authentication key for accessing Gemini API services.
	APIKey string `yaml:"api-key" json:"api-key"`

	// Priority controls selection preference when multiple credentials match.
	// Higher values are preferred; defaults to 0.
	Priority int `yaml:"priority,omitempty" json:"priority,omitempty"`

	// Prefix optionally namespaces models for this credential (e.g., "teamA/gemini-3-pro-preview").
	Prefix string `yaml:"prefix,omitempty" json:"prefix,omitempty"`

	// BaseURL optionally overrides the Gemini API endpoint.
	BaseURL string `yaml:"base-url,omitempty" json:"base-url,omitempty"`

	// ProxyURL optionally overrides the global proxy for this API key.
	ProxyURL string `yaml:"proxy-url,omitempty" json:"proxy-url,omitempty"`

	// Models defines upstream model names and aliases for request routing.
	Models []GeminiModel `yaml:"models,omitempty" json:"models,omitempty"`

	// Headers optionally adds extra HTTP headers for requests sent with this key.
	Headers map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`

	// ExcludedModels lists model IDs that should be excluded for this provider.
	ExcludedModels []string `yaml:"excluded-models,omitempty" json:"excluded-models,omitempty"`
}

func (k GeminiKey) GetAPIKey() string  { return k.APIKey }
func (k GeminiKey) GetBaseURL() string { return k.BaseURL }

// GeminiModel describes a mapping between an alias and the actual upstream model name.
type GeminiModel struct {
	// IsCompat preserves compatibility-only thinking blocks; false keeps native validation.
	IsCompat bool `yaml:"is-compat,omitempty" json:"is-compat,omitempty"`
	// Thinking overrides the model's declared reasoning capability; nil inherits.
	Thinking *registry.ThinkingSupport `yaml:"thinking,omitempty" json:"thinking,omitempty"`
	// MaxContextLength overrides the advertised window; zero inherits the catalog.
	MaxContextLength int `yaml:"max-context-length,omitempty" json:"max-context-length,omitempty"`
	// DisplayName is an optional catalog label; blank inherits the model label.
	DisplayName string `yaml:"display-name,omitempty" json:"display-name,omitempty"`
	// Name is the upstream model identifier used when issuing requests.
	Name string `yaml:"name" json:"name"`

	// Alias is the client-facing model name that maps to Name.
	Alias string `yaml:"alias" json:"alias"`

	// ForceMapping rewrites upstream response model fields back to Alias.
	ForceMapping bool `yaml:"force-mapping,omitempty" json:"force-mapping,omitempty"`
}

func (m GeminiModel) GetName() string                        { return m.Name }
func (m GeminiModel) GetIsCompat() bool                      { return m.IsCompat }
func (m GeminiModel) GetDisplayName() string                 { return m.DisplayName }
func (m GeminiModel) GetMaxContextLength() int               { return m.MaxContextLength }
func (m GeminiModel) GetAlias() string                       { return m.Alias }
func (m GeminiModel) GetForceMapping() bool                  { return m.ForceMapping }
func (m GeminiModel) GetThinking() *registry.ThinkingSupport { return m.Thinking }

// OpenAICompatibility represents the configuration for OpenAI API compatibility
// with external providers, allowing model aliases to be routed through OpenAI API format.
type OpenAICompatibility struct {
	ServiceTierSettings `yaml:",inline"`
	APIManagement       `yaml:",inline"`
	RequestScopedErrors []RequestScopedErrorRule `yaml:"request-scoped-errors,omitempty" json:"request-scoped-errors,omitempty"`
	// RequestRetry applies to credentials of this provider. Nil inherits;
	// negative values act as zero. Values above MaxCredentialRequestRetry are invalid.
	RequestRetry *int `yaml:"request-retry,omitempty" json:"request-retry,omitempty"`
	// Name is the identifier for this OpenAI compatibility configuration.
	Name string `yaml:"name" json:"name"`

	// Priority controls selection preference when multiple providers or credentials match.
	// Higher values are preferred; defaults to 0.
	Priority int `yaml:"priority,omitempty" json:"priority,omitempty"`

	// Disabled keeps the provider configuration persisted but prevents it from being registered.
	Disabled bool `yaml:"disabled,omitempty" json:"disabled,omitempty"`

	// Prefix optionally namespaces model aliases for this provider (e.g., "teamA/kimi-k2").
	Prefix string `yaml:"prefix,omitempty" json:"prefix,omitempty"`

	// BaseURL is the base URL for the external OpenAI-compatible API endpoint.
	BaseURL string `yaml:"base-url" json:"base-url"`

	// APIKeyEntries defines API keys with optional per-key proxy configuration.
	APIKeyEntries []OpenAICompatibilityAPIKey `yaml:"api-key-entries,omitempty" json:"api-key-entries,omitempty"`

	// Models defines the model configurations including aliases for routing.
	Models []OpenAICompatibilityModel `yaml:"models" json:"models"`

	// Headers optionally adds extra HTTP headers for requests sent to this provider.
	Headers map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
}

// OpenAICompatibilityAPIKey represents an API key configuration with optional proxy setting.
type OpenAICompatibilityAPIKey struct {
	ServiceTierSettings `yaml:",inline"`
	APIManagement       `yaml:",inline"`
	Disabled            bool                        `yaml:"disabled,omitempty" json:"disabled,omitempty"`
	Priority            *int                        `yaml:"priority,omitempty" json:"priority,omitempty"`
	Models              *[]OpenAICompatibilityModel `yaml:"models,omitempty" json:"models,omitempty"`
	// Weight applies to this credential, independently of the provider priority.
	Weight *int `yaml:"weight,omitempty" json:"weight,omitempty"`
	// APIKey is the authentication key for accessing the external API services.
	APIKey string `yaml:"api-key" json:"api-key"`

	// ProxyURL overrides the global proxy setting for this API key if provided.
	ProxyURL string `yaml:"proxy-url,omitempty" json:"proxy-url,omitempty"`
}

// OpenAICompatibilityModel represents a model configuration for OpenAI compatibility,
// including the actual model name and its alias for API routing.
type OpenAICompatibilityModel struct {
	// InputModalities overrides advertised input capabilities. An empty list
	// inherits the catalog; explicitly selecting only text also flattens tool
	// results and replaces their image parts with an unsupported-image marker.
	InputModalities []string `yaml:"input-modalities,omitempty" json:"input-modalities,omitempty"`
	// MaxContextLength overrides the advertised window; zero inherits the catalog.
	MaxContextLength int `yaml:"max-context-length,omitempty" json:"max-context-length,omitempty"`
	// DisplayName is an optional catalog label; blank inherits the model label.
	DisplayName string `yaml:"display-name,omitempty" json:"display-name,omitempty"`
	// Name is the actual model name used by the external provider.
	Name string `yaml:"name" json:"name"`

	// Alias is the model name alias that clients will use to reference this model.
	Alias string `yaml:"alias" json:"alias"`

	// ForceMapping rewrites upstream response model fields back to Alias.
	ForceMapping bool `yaml:"force-mapping,omitempty" json:"force-mapping,omitempty"`

	// Thinking configures the thinking/reasoning capability for this model.
	// If nil, the model defaults to level-based reasoning with levels ["low", "medium", "high"].
	Thinking *registry.ThinkingSupport `yaml:"thinking,omitempty" json:"thinking,omitempty"`
}

func (m OpenAICompatibilityModel) GetName() string                        { return m.Name }
func (m OpenAICompatibilityModel) GetIsCompat() bool                      { return false }
func (m OpenAICompatibilityModel) GetDisplayName() string                 { return m.DisplayName }
func (m OpenAICompatibilityModel) GetMaxContextLength() int               { return m.MaxContextLength }
func (m OpenAICompatibilityModel) GetAlias() string                       { return m.Alias }
func (m OpenAICompatibilityModel) GetForceMapping() bool                  { return m.ForceMapping }
func (m OpenAICompatibilityModel) GetThinking() *registry.ThinkingSupport { return m.Thinking }

func (m OpenAICompatibilityModel) GetInputModalities() []string {
	modalities, _ := NormalizeModelInputModalities(m.InputModalities)
	return modalities
}
