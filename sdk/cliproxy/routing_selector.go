package cliproxy

import (
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Only these effective settings construct the selector. Request limits,
// priority overrides and permissions are published separately by Manager.SetConfig.
type routingSelectorSettings struct {
	strategy                   string
	fillRange                  int
	affinity, failover, across bool
	subagents, lcp             bool
	useHistory                 bool
	ttl                        time.Duration
}

func routingSelectorSettingsForConfig(cfg *config.Config) routingSelectorSettings {
	settings := routingSelectorSettings{strategy: normalizeRuntimeRoutingStrategy(cfg.Routing.Strategy), fillRange: 1}
	if settings.strategy == "fill-first" {
		settings.fillRange = config.NormalizeFillFirstRange(cfg.Routing.FillFirstRange)
	}
	settings.affinity = cfg.Routing.SessionAffinity || cfg.Routing.ClaudeCodeSessionAffinity
	if !settings.affinity {
		return settings
	}
	settings.failover = cfg.Routing.SessionAffinityFailover == nil || *cfg.Routing.SessionAffinityFailover
	settings.across = cfg.Routing.SessionAffinityAcrossPriorities
	settings.subagents = cfg.Routing.SessionAffinity && cfg.Routing.SessionAffinitySubagents
	settings.useHistory = cfg.Routing.SessionAffinityHistoryEnabled()
	settings.lcp = cfg.Routing.SessionAffinity && cfg.Routing.SessionAffinityLCP
	settings.ttl = time.Hour
	if parsed, err := time.ParseDuration(strings.TrimSpace(cfg.Routing.SessionAffinityTTL)); err == nil && parsed > 0 {
		settings.ttl = parsed
	}
	return settings
}

func normalizeRuntimeRoutingStrategy(strategy string) string {
	if canonical, ok := config.NormalizeRoutingStrategy(strategy); ok {
		return canonical
	}
	return "round-robin"
}

// Build from the same normalized settings used to decide whether to replace
// a selector. Keep cache allocation out of comparisons and validation.
func (settings routingSelectorSettings) build() coreauth.Selector {
	var base coreauth.Selector
	switch settings.strategy {
	case "fill-first":
		base = &coreauth.FillFirstSelector{Range: settings.fillRange}
	case "random":
		base = &coreauth.RandomSelector{}
	case "weighted-round-robin":
		base = &coreauth.WeightedRoundRobinSelector{}
	default:
		base = &coreauth.RoundRobinSelector{}
	}
	if !settings.affinity {
		return base
	}
	return coreauth.NewSessionAffinitySelectorWithConfig(coreauth.SessionAffinityConfig{
		Fallback:         base,
		TTL:              settings.ttl,
		Failover:         &settings.failover,
		AcrossPriorities: settings.across,
		Subagents:        settings.subagents,
		UseHistory:       &settings.useHistory,
		LCP:              settings.lcp,
	})
}
