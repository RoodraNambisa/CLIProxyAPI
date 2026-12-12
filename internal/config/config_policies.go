package config

// QuotaExceeded defines the behavior when API quota limits are exceeded.
// It provides configuration options for automatic failover mechanisms.
type QuotaExceeded struct {
	// SwitchProject indicates whether to automatically switch to another project when a quota is exceeded.
	SwitchProject bool `yaml:"switch-project" json:"switch-project"`

	// SwitchPreviewModel indicates whether to automatically switch to a preview model when a quota is exceeded.
	SwitchPreviewModel bool `yaml:"switch-preview-model" json:"switch-preview-model"`

	// AntigravityCredits indicates whether to retry Antigravity quota_exhausted 429s once
	// on the same credential with enabledCreditTypes=["GOOGLE_ONE_AI"].
	AntigravityCredits bool `yaml:"antigravity-credits" json:"antigravity-credits"`
}

// AuthMaintenanceConfig controls optional background handling of auth files
// that repeatedly fail with terminal or quota-related errors.
type AuthMaintenanceConfig struct {
	// Enable starts the background maintenance queue when true.
	Enable bool `yaml:"enable" json:"enable"`
	// ScanIntervalSeconds defines how often the runtime auth set is scanned for delete candidates.
	ScanIntervalSeconds int `yaml:"scan-interval-seconds" json:"scan-interval-seconds"`
	// DeleteIntervalSeconds defines the stagger interval between queued deletions.
	DeleteIntervalSeconds int `yaml:"delete-interval-seconds" json:"delete-interval-seconds"`
	// DeleteStatusCodes defines HTTP status codes that should trigger deletion immediately.
	DeleteStatusCodes []int `yaml:"delete-status-codes" json:"delete-status-codes"`
	// DisableStatusCodes defines HTTP status codes that should disable auths without deleting files.
	DisableStatusCodes []int `yaml:"disable-status-codes" json:"disable-status-codes"`
	// DeleteQuotaExceeded enables deletion for auths that repeatedly hit quota limits.
	DeleteQuotaExceeded bool `yaml:"delete-quota-exceeded" json:"delete-quota-exceeded"`
	// QuotaStrikeThreshold is the minimum number of 429 hits required before the delete path triggers.
	QuotaStrikeThreshold int `yaml:"quota-strike-threshold" json:"quota-strike-threshold"`
	// DisableQuotaExceeded enables disable-only handling for auths that repeatedly hit quota limits.
	DisableQuotaExceeded bool `yaml:"disable-quota-exceeded" json:"disable-quota-exceeded"`
	// DisableQuotaStrikeThreshold is the minimum number of 429 hits required before the disable-only path triggers.
	DisableQuotaStrikeThreshold int `yaml:"disable-quota-strike-threshold" json:"disable-quota-strike-threshold"`
}

// FixedErrorCooldownRule defines a custom cooldown for a stable upstream error.
type FixedErrorCooldownRule struct {
	// StatusCode optionally restricts the rule to one HTTP status code.
	// Set to 0 or omit it to match by message only.
	StatusCode int `yaml:"status-code" json:"status-code"`
	// MessageContains optionally matches a substring in the upstream error message, case-insensitively.
	MessageContains string `yaml:"message-contains,omitempty" json:"message-contains,omitempty"`
	// CooldownSeconds is the cooldown duration applied when the rule matches. Must be greater than 0.
	CooldownSeconds int `yaml:"cooldown-seconds" json:"cooldown-seconds"`
	// Scope controls whether the rule cools only the model or the whole auth. Valid values: model, auth.
	Scope string `yaml:"scope,omitempty" json:"scope,omitempty"`
}

// NonRetryableErrorRule marks a stable upstream error as request-scoped so the router will not retry it.
type NonRetryableErrorRule struct {
	// StatusCode optionally restricts the rule to one HTTP status code. Set to 0 or omit it to ignore status.
	StatusCode int `yaml:"status-code" json:"status-code"`
	// Type matches error.type or top-level type case-insensitively.
	Type string `yaml:"type,omitempty" json:"type,omitempty"`
	// Code matches error.code or top-level code case-insensitively.
	Code string `yaml:"code,omitempty" json:"code,omitempty"`
	// MessageContains matches a substring in error.message, message, or the raw error string case-insensitively.
	MessageContains string `yaml:"message-contains,omitempty" json:"message-contains,omitempty"`
}

// AuthModelExclusionRule removes models from credentials that match non-secret auth metadata.
type AuthModelExclusionRule struct {
	// Models are route model IDs to remove before applying model prefixes. Use "-all"
	// as the first item and "+model-id" entries to keep only selected models.
	Models []string `yaml:"models" json:"models"`
	// Providers optionally restricts the rule to provider keys.
	Providers []string `yaml:"providers,omitempty" json:"providers,omitempty"`
	// Priorities optionally restricts the rule to credential priorities.
	Priorities []int `yaml:"priorities,omitempty" json:"priorities,omitempty"`
	// KeywordContains matches non-secret identity fields case-insensitively.
	KeywordContains []string `yaml:"keyword-contains,omitempty" json:"keyword-contains,omitempty"`
	// DisableImageGeneration disables Codex image-generation capability for matching credentials.
	DisableImageGeneration bool `yaml:"disable-image-generation,omitempty" json:"disable-image-generation,omitempty"`
	// DisableImageGenerationPriorities narrows the image restriction within this rule.
	// An empty list preserves the restriction for every credential matched by the rule.
	DisableImageGenerationPriorities []int `yaml:"disable-image-generation-priorities,omitempty" json:"disable-image-generation-priorities,omitempty"`
}

// DisabledImageGenerationToolErrorConfig defines the response for disabled image_generation tool requests.
type DisabledImageGenerationToolErrorConfig struct {
	StatusCode int    `yaml:"status-code" json:"status-code"`
	Message    string `yaml:"message" json:"message"`
	Type       string `yaml:"type" json:"type"`
	Code       string `yaml:"code" json:"code"`
}

// RequestBodyReleaseConfig controls timed release of retained request body copies.
type RequestBodyReleaseConfig struct {
	Enable       bool  `yaml:"enable" json:"enable"`
	LogOnly      bool  `yaml:"log-only" json:"log-only"`
	AfterSeconds int   `yaml:"after-seconds" json:"after-seconds"`
	MinBodyBytes int64 `yaml:"min-body-bytes" json:"min-body-bytes"`
}

// RequestBodyAuditConfig defines byte-level request body keyword blocking for model APIs.
type RequestBodyAuditConfig struct {
	Enable bool `yaml:"enable" json:"enable"`
	// Keywords are UTF-8 strings matched against the raw request body bytes.
	Keywords []string `yaml:"keywords,omitempty" json:"keywords,omitempty"`
	// KeywordsBase64 are raw byte keywords encoded as base64 for YAML/JSON transport.
	KeywordsBase64 []string `yaml:"keywords-base64,omitempty" json:"keywords-base64,omitempty"`
	// CaseSensitive controls case folding before byte matching.
	CaseSensitive bool `yaml:"case-sensitive" json:"case-sensitive"`
	// MaxBodyBytes limits bytes read for auditing. Set 0 to read the complete request body.
	MaxBodyBytes int64 `yaml:"max-body-bytes,omitempty" json:"max-body-bytes,omitempty"`
	// RejectOversize rejects bodies larger than MaxBodyBytes when MaxBodyBytes > 0.
	RejectOversize bool                        `yaml:"reject-oversize" json:"reject-oversize"`
	Error          RequestBodyAuditErrorConfig `yaml:"error" json:"error"`

	compiledKeywords [][]byte `yaml:"-" json:"-"`
}

// RequestBodyAuditErrorConfig defines the response returned when request body audit blocks a request.
type RequestBodyAuditErrorConfig struct {
	StatusCode int    `yaml:"status-code" json:"status-code"`
	Message    string `yaml:"message" json:"message"`
	Type       string `yaml:"type" json:"type"`
	Code       string `yaml:"code,omitempty" json:"code,omitempty"`
}

// OAuthModelAlias defines a model ID alias for a specific channel.
// It maps the upstream model name (Name) to the client-visible alias (Alias).
// When Fork is true, the alias is added as an additional model in listings while
// keeping the original model ID available.
type OAuthModelAlias struct {
	// DisplayName is an optional catalog label; blank inherits the model label.
	DisplayName  string `yaml:"display-name,omitempty" json:"display-name,omitempty"`
	Name         string `yaml:"name" json:"name"`
	Alias        string `yaml:"alias" json:"alias"`
	Fork         bool   `yaml:"fork,omitempty" json:"fork,omitempty"`
	ForceMapping bool   `yaml:"force-mapping,omitempty" json:"force-mapping,omitempty"`
}

// CodexCustomModel defines a client-visible Codex OAuth model and the plan groups that may use it.
type CodexCustomModel struct {
	ID          string   `yaml:"id" json:"id"`
	DisplayName string   `yaml:"display-name,omitempty" json:"display-name,omitempty"`
	Groups      []string `yaml:"groups" json:"groups"`
}

// PayloadConfig defines default and override parameter rules applied to provider payloads.
type PayloadConfig struct {
	Replace []PayloadReplaceRule `yaml:"replace" json:"replace"`
	// Default defines rules that only set parameters when they are missing in the payload.
	Default []PayloadRule `yaml:"default" json:"default"`
	// DefaultRaw defines rules that set raw JSON values only when they are missing.
	DefaultRaw []PayloadRule `yaml:"default-raw" json:"default-raw"`
	// Override defines rules that always set parameters, overwriting any existing values.
	Override []PayloadRule `yaml:"override" json:"override"`
	// OverrideRaw defines rules that always set raw JSON values, overwriting any existing values.
	OverrideRaw []PayloadRule `yaml:"override-raw" json:"override-raw"`
	// Filter defines rules that remove parameters from the payload by JSON path.
	Filter []PayloadFilterRule `yaml:"filter" json:"filter"`
}

// PayloadFilterRule describes a rule to remove specific JSON paths from matching model payloads.
type PayloadFilterRule struct {
	// Models lists model entries with name pattern and protocol constraint.
	Models []PayloadModelRule `yaml:"models" json:"models"`
	// Params lists JSON paths (gjson/sjson syntax) to remove from the payload.
	Params []string `yaml:"params" json:"params"`
}

// PayloadRule describes a single rule targeting a list of models with parameter updates.
type PayloadRule struct {
	// Models lists model entries with name pattern and protocol constraint.
	Models []PayloadModelRule `yaml:"models" json:"models"`
	// Params maps JSON paths (gjson/sjson syntax) to values written into the payload.
	// For *-raw rules, values are treated as raw JSON fragments (strings are used as-is).
	Params map[string]any `yaml:"params" json:"params"`
}

// PayloadModelRule ties a model name pattern to a specific translator protocol.
type PayloadModelRule struct {
	FromProtocol string `yaml:"from-protocol,omitempty" json:"from-protocol,omitempty"`
	// Name is the model name or wildcard pattern (e.g., "gpt-*", "*-5", "gemini-*-pro").
	Name string `yaml:"name" json:"name"`
	// Protocol restricts the rule to a specific translator format (e.g., "gemini", "responses").
	Protocol string `yaml:"protocol" json:"protocol"`
}
