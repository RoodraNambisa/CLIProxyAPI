package config

import (
	"fmt"
	"strings"
)

// CodexHeaderDefaults configures header values injected into Codex model
// requests for OAuth/file-backed auth. With software identity enforcement,
// UserAgent is canonical; BetaFeatures remains a client fallback.
type CodexHeaderDefaults struct {
	UserAgent    string `yaml:"user-agent" json:"user-agent"`
	Originator   string `yaml:"originator" json:"originator"`
	BetaFeatures string `yaml:"beta-features" json:"beta-features"`
}

// CodexConfig configures provider-wide Codex request behavior.
type CodexConfig struct {
	TimeContext CodexTimeContextConfig `yaml:"time-context,omitempty" json:"time-context"`
	// AllowClientServiceTier permits client tier selection before administrator payload rules.
	AllowClientServiceTier bool `yaml:"allow-client-service-tier" json:"allow-client-service-tier"`
	// ServiceTierRules declares available client tiers and defaults by model.
	ServiceTierRules []CodexServiceTierRule `yaml:"service-tier-rules" json:"service-tier-rules"`
	// UpstreamRequestCompression opts official Codex HTTP requests into zstd.
	UpstreamRequestCompression         string `yaml:"upstream-request-compression,omitempty" json:"upstream-request-compression"`
	UpstreamRequestCompressionMinBytes *int   `yaml:"upstream-request-compression-min-bytes,omitempty" json:"upstream-request-compression-min-bytes,omitempty"`
	// Nil keeps the legacy upstream-only negotiation with uncompressed writes.
	WebsocketCompression *bool `yaml:"websocket-compression,omitempty" json:"websocket-compression,omitempty"`
	// BaseURL overrides the default Codex OAuth model endpoint, not OAuth or quota endpoints.
	BaseURL string `yaml:"base-url" json:"base-url"`
	// AutoCookie passively stores allowlisted upstream cookies per credential.
	AutoCookie bool `yaml:"auto-cookie" json:"auto-cookie"`
	// AutoCookieOverride defaults to taking ownership of the outbound Cookie header.
	AutoCookieOverride *bool `yaml:"auto-cookie-override,omitempty" json:"auto-cookie-override,omitempty"`
	// LiveEnabled admits new realtime sessions, credentials and connections.
	LiveEnabled bool `yaml:"live-enabled" json:"live-enabled"`
	// LiveMediaRelay controls in-process WebRTC media forwarding independently of admission.
	LiveMediaRelay CodexLiveMediaRelayConfig `yaml:"live-media-relay" json:"live-media-relay"`
	// OptimizeMultiAgentV2 prepares collaboration tools for official Codex clients.
	OptimizeMultiAgentV2 bool `yaml:"optimize-multi-agent-v2" json:"optimize-multi-agent-v2"`
	// OrphanDelegationCompatibility repairs known orphan app delegation results in subagents.
	OrphanDelegationCompatibility bool `yaml:"orphan-delegation-compatibility" json:"orphan-delegation-compatibility"`
	// ResponseSteering permits response.steer on bound native WebSocket sessions.
	ResponseSteering bool `yaml:"response-steering" json:"response-steering"`
	// StreamBootstrapBuffering holds bounded pre-output metadata to detect retryable overloads.
	StreamBootstrapBuffering bool   `yaml:"stream-bootstrap-buffering" json:"stream-bootstrap-buffering"`
	StreamBootstrapTimeout   string `yaml:"stream-bootstrap-timeout,omitempty" json:"stream-bootstrap-timeout"`
	// EstimateClaudeInputTokens fills empty Claude message_start input usage with a local estimate.
	EstimateClaudeInputTokens bool `yaml:"estimate-claude-input-tokens" json:"estimate-claude-input-tokens"`
	// ObserveQuota records passive Codex quota signals. Actions require QuotaAutoDisable.
	ObserveQuota     bool                        `yaml:"observe-quota" json:"observe-quota"`
	QuotaAutoDisable CodexQuotaAutoDisableConfig `yaml:"quota-auto-disable" json:"quota-auto-disable"`
	// PassthroughPromptCacheKey pins client cache keys and session IDs after identity projection.
	PassthroughPromptCacheKey             bool                     `yaml:"passthrough-prompt-cache-key" json:"passthrough-prompt-cache-key"`
	IdentityConfuseRequireSessionAffinity *bool                    `yaml:"identity-confuse-require-session-affinity,omitempty" json:"identity-confuse-require-session-affinity,omitempty"`
	IdentityConfuseRestoreResponse        *bool                    `yaml:"identity-confuse-restore-response,omitempty" json:"identity-confuse-restore-response,omitempty"`
	IdentityConfuse                       bool                     `yaml:"identity-confuse" json:"identity-confuse"`
	SpoofSessionIdentity                  bool                     `yaml:"spoof-session-identity" json:"spoof-session-identity"`
	TurnStatePolicy                       CodexTurnStatePolicy     `yaml:"turn-state-policy" json:"turn-state-policy"`
	StateOverride                         CodexStateOverrideConfig `yaml:"state-override" json:"state-override"`
	ResponseGuard                         CodexResponseGuardConfig `yaml:"response-guard,omitempty" json:"response-guard"`
	EnforceSoftwareIdentity               *bool                    `yaml:"enforce-software-identity,omitempty" json:"enforce-software-identity,omitempty"`
}

// CodexTurnStatePolicy controls how client turn-state headers are forwarded to Codex OAuth upstreams.
type CodexTurnStatePolicy string

const (
	CodexTurnStatePolicyPassthrough       CodexTurnStatePolicy = "passthrough"
	CodexTurnStatePolicyGuardCrossAccount CodexTurnStatePolicy = "guard-cross-account"
	CodexTurnStatePolicySameAccountOnly   CodexTurnStatePolicy = "same-account-only"
	CodexTurnStatePolicyStrip             CodexTurnStatePolicy = "strip"
)

// NormalizeCodexTurnStatePolicy validates and canonicalizes the configured policy.
func NormalizeCodexTurnStatePolicy(value CodexTurnStatePolicy) (CodexTurnStatePolicy, error) {
	normalized := CodexTurnStatePolicy(strings.ToLower(strings.TrimSpace(string(value))))
	if normalized == "" {
		return CodexTurnStatePolicyGuardCrossAccount, nil
	}
	switch normalized {
	case CodexTurnStatePolicyPassthrough,
		CodexTurnStatePolicyGuardCrossAccount,
		CodexTurnStatePolicySameAccountOnly,
		CodexTurnStatePolicyStrip:
		return normalized, nil
	default:
		return "", fmt.Errorf("codex.turn-state-policy must be passthrough, guard-cross-account, same-account-only, or strip")
	}
}

// ResolvedTurnStatePolicy returns the effective policy for runtime-created configurations.
func (c CodexConfig) ResolvedTurnStatePolicy() CodexTurnStatePolicy {
	policy, err := NormalizeCodexTurnStatePolicy(c.TurnStatePolicy)
	if err != nil {
		return CodexTurnStatePolicyGuardCrossAccount
	}
	return policy
}

// ResolvedEnforceSoftwareIdentity returns whether Codex OAuth requests use a
// normalized User-Agent, Originator, and Version tuple. The default is enabled.
func (c CodexConfig) ResolvedEnforceSoftwareIdentity() bool {
	return c.EnforceSoftwareIdentity == nil || *c.EnforceSoftwareIdentity
}

// CodexFingerprintConfig controls optional Codex upstream fingerprinting.
type CodexFingerprintConfig struct {
	JA3                     bool `yaml:"ja3" json:"ja3"`
	ForceHTTP1              bool `yaml:"force-http1" json:"force-http1"`
	ImagesForceHTTP1        bool `yaml:"images-force-http1" json:"images-force-http1"`
	SessionIdentityPoolSize int  `yaml:"session-identity-pool-size,omitempty" json:"session-identity-pool-size,omitempty"`
	// DefaultMode is persisted only on future Codex uploads that omit codex_fingerprint_mode.
	DefaultMode string `yaml:"default-mode" json:"default-mode"`
}

// ResolvedDefaultMode returns the upload default while preserving the legacy device behavior.
func (cfg CodexFingerprintConfig) ResolvedDefaultMode() string {
	mode, err := NormalizeCodexFingerprintMode(cfg.DefaultMode)
	if err != nil {
		return DefaultCodexFingerprintMode
	}
	return mode
}

// ResolvedSessionIdentityPoolSize returns the configured pool size or the
// default for zero-valued in-memory configurations.
func (cfg CodexFingerprintConfig) ResolvedSessionIdentityPoolSize() int {
	if cfg.SessionIdentityPoolSize < 1 || cfg.SessionIdentityPoolSize > MaxCodexSessionIdentityPoolSize {
		return DefaultCodexSessionIdentityPoolSize
	}
	return cfg.SessionIdentityPoolSize
}

// NormalizeCodexFingerprintMode validates a Codex credential fingerprint mode.
func NormalizeCodexFingerprintMode(value string) (string, error) {
	mode := strings.ToLower(strings.TrimSpace(value))
	if mode == "" {
		return DefaultCodexFingerprintMode, nil
	}
	switch mode {
	case "off", "device", "session", "full":
		return mode, nil
	default:
		return "", fmt.Errorf("codex-fingerprint.default-mode must be off, device, session, or full")
	}
}
