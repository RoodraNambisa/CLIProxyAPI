package api

import "github.com/router-for-me/CLIProxyAPI/v6/internal/config"

// sdkHandlerConfig copies derived provider policies without modifying the
// saved configuration or sharing a mutable policy with an in-flight request.
func sdkHandlerConfig(cfg *config.Config) *config.SDKConfig {
	if cfg == nil {
		return nil
	}
	snapshot := cfg.SDKConfig
	snapshot.CooldownStatusCode = cfg.Routing.Cooldown.StatusCode
	if cfg.CommercialMode {
		snapshot.RequestLog = false
	}
	snapshot.CodexWebsocketCompression = cfg.Codex.WebsocketCompression != nil && *cfg.Codex.WebsocketCompression
	snapshot.CodexAllowClientServiceTier = cfg.Codex.AllowClientServiceTier
	snapshot.CodexServiceTierRules = config.CloneCodexServiceTierRules(cfg.Codex.ServiceTierRules)
	snapshot.CodexOptimizeMultiAgentV2 = cfg.Codex.OptimizeMultiAgentV2
	snapshot.CodexOrphanDelegationCompatibility = cfg.Codex.OrphanDelegationCompatibility
	snapshot.CodexResponseSteering = cfg.Codex.ResponseSteering
	return &snapshot
}
