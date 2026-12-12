package auth

import (
	"context"
	"encoding/json"
	"maps"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

const (
	TierPolicyField = "service-tier-policy"
	TierModelsField = "service-tier-models"
)

// ValidateFileServiceTiers runs only when importing or editing an auth file.
func ValidateFileServiceTiers(a *Auth) error {
	if a == nil || !isCodexProvider(a, "") {
		return nil
	}
	policy, models := a.Metadata[TierPolicyField], a.Metadata[TierModelsField]
	if policy == nil && models == nil {
		return nil
	}
	b, err := json.Marshal(map[string]any{TierPolicyField: policy, TierModelsField: models})
	if err != nil {
		return err
	}
	var s config.ServiceTierSettings
	if err = json.Unmarshal(b, &s); err != nil {
		return err
	}
	return s.Validate()
}

type channelTierPolicy struct {
	own, parent config.ServiceTierSettings
}

func (p channelTierPolicy) active() bool {
	return config.ExplicitServiceTierPolicy(p.own.ServiceTierPolicy) || config.ExplicitServiceTierPolicy(p.parent.ServiceTierPolicy) || len(p.own.ServiceTierModels) > 0 || len(p.parent.ServiceTierModels) > 0
}

// SetUnmanagedServiceTiers retains only settings from this synthesized revision.
// Managed records use the indexed routing snapshot instead.
func (a *Auth) SetUnmanagedServiceTiers(ref config.APICredentialRef) {
	c := channelTierPolicy{own: ref.TierSettings()}
	if ref.Parent != nil && ref.KeyPosition >= 0 {
		c.parent = ref.Parent.ServiceTierSettings
	}
	if c.active() {
		a.unmanagedTiers = &c
	} else {
		a.unmanagedTiers = nil
	}
}

func compileChannelTiers(cfg *config.Config) map[string]channelTierPolicy {
	var out map[string]channelTierPolicy
	add := func(id string, own, parent config.ServiceTierSettings) {
		if id == "" || !(channelTierPolicy{own, parent}).active() {
			return
		}
		if out == nil {
			out = make(map[string]channelTierPolicy)
		}
		own.ServiceTierModels = maps.Clone(own.ServiceTierModels)
		out[id] = channelTierPolicy{own, parent}
	}
	for i := range cfg.CodexKey {
		c := &cfg.CodexKey[i]
		add(c.CredentialID, c.ServiceTierSettings, config.ServiceTierSettings{})
	}
	for i := range cfg.OpenAICompatibility {
		p := &cfg.OpenAICompatibility[i]
		parent := p.ServiceTierSettings
		parent.ServiceTierModels = maps.Clone(parent.ServiceTierModels)
		add(p.CredentialID, parent, config.ServiceTierSettings{})
		for j := range p.APIKeyEntries {
			c := &p.APIKeyEntries[j]
			add(c.CredentialID, c.ServiceTierSettings, parent)
		}
	}
	return out
}

func (p channelTierPolicy) resolve(model string) (string, string) {
	if v := p.own.ServiceTierModels[model]; config.ExplicitServiceTierPolicy(v) {
		return v, "model"
	}
	if v := p.own.ServiceTierPolicy; config.ExplicitServiceTierPolicy(v) {
		return v, "credential"
	}
	if v := p.parent.ServiceTierModels[model]; config.ExplicitServiceTierPolicy(v) {
		return v, "channel-model"
	}
	if v := p.parent.ServiceTierPolicy; config.ExplicitServiceTierPolicy(v) {
		return v, "channel"
	}
	return "", ""
}

// ResolveServiceTierPolicy uses the selected attempt, after model alias resolution.
// The empty result leaves the legacy payload pipeline in control.
func ResolveServiceTierPolicy(ctx context.Context, cfg *config.Config, a *Auth, model string) (string, string) {
	snapshot := routingPolicyFromContext(ctx)
	if a != nil {
		if id := a.Attributes["config_id"]; id != "" {
			var c channelTierPolicy
			if a.unmanagedTiers != nil {
				c = *a.unmanagedTiers
			} else if snapshot != nil {
				c = snapshot.channelTiers[id]
			} else if ref, ok := cfg.APICredentialByID(id); ok {
				c.own = ref.TierSettings()
				if ref.Parent != nil && ref.KeyPosition >= 0 {
					c.parent = ref.Parent.ServiceTierSettings
				}
			}
			if value, src := c.resolve(model); value != "" {
				return value, src
			}
		} else if a.Metadata != nil && (a.Metadata[TierPolicyField] != nil || a.Metadata[TierModelsField] != nil) && isCodexProvider(a, "") {
			if value := fileServiceTierModel(a, model); config.ExplicitServiceTierPolicy(value) {
				return value, "model"
			}
			if v, _ := a.Metadata[TierPolicyField].(string); config.ExplicitServiceTierPolicy(v) {
				return v, "credential"
			}
		}
	}
	if snapshot != nil {
		if snapshot.priorityTiers != nil {
			if v := snapshot.priorityTiers[authPriority(a)]; v != "" {
				return v, "priority"
			}
		}
		if v := snapshot.serviceTier; config.ExplicitServiceTierPolicy(v) {
			return v, "global"
		}
	} else if cfg != nil {
		// Direct SDK execution without a routing manager.
		if v := configuredPriorityTier(cfg, authPriority(a)); v != "" {
			return v, "priority"
		}
		if v := cfg.Routing.ServiceTierPolicy; config.ExplicitServiceTierPolicy(v) {
			return v, "global"
		}
	}
	return "", ""
}

func fileServiceTierModel(a *Auth, model string) string {
	switch models := a.Metadata[TierModelsField].(type) {
	case map[string]any:
		value, _ := models[model].(string)
		return value
	case map[string]string:
		return models[model]
	}
	return ""
}

func configuredPriorityTier(cfg *config.Config, priority int) string {
	for i := range cfg.Routing.PriorityOverrides {
		rule := &cfg.Routing.PriorityOverrides[i]
		if rule.Priority == priority && config.ExplicitServiceTierPolicy(rule.ServiceTierPolicy) {
			return rule.ServiceTierPolicy
		}
	}
	return ""
}

// ServiceTierLayer exposes only the policy for the requested model at one scope.
type ServiceTierLayer struct {
	Source   string `json:"source"`
	Policy   string `json:"policy"`
	Selected bool   `json:"selected"`
}

// ServiceTierDecision describes the first explicit policy and all applicable scopes.
type ServiceTierDecision struct {
	Priority int                `json:"priority"`
	Layers   []ServiceTierLayer `json:"layers"`
	Source   string             `json:"source"`
	Policy   string             `json:"policy"`
}

// ExplainServiceTierPolicy evaluates a managed credential against one published
// config. Only previews collect lower-priority settings after the first match.
func ExplainServiceTierPolicy(cfg *config.Config, a *Auth, model string) ServiceTierDecision {
	policy, source := ResolveServiceTierPolicy(context.Background(), cfg, a, model)
	if policy == "" {
		policy, source = "inherit", "inherit"
	}
	d := ServiceTierDecision{Priority: authPriority(a), Source: source, Policy: policy, Layers: make([]ServiceTierLayer, 0, 6)}
	add := func(scope, value string) {
		if !config.ExplicitServiceTierPolicy(value) {
			value = "inherit"
		}
		d.Layers = append(d.Layers, ServiceTierLayer{Source: scope, Policy: value, Selected: scope == source})
	}
	if a != nil {
		if id := a.Attributes["config_id"]; id != "" {
			if ref, ok := cfg.APICredentialByID(id); ok {
				own := ref.TierSettings()
				add("model", own.ServiceTierModels[model])
				add("credential", own.ServiceTierPolicy)
				if ref.Parent != nil && ref.KeyPosition >= 0 {
					add("channel-model", ref.Parent.ServiceTierModels[model])
					add("channel", ref.Parent.ServiceTierPolicy)
				}
			}
		} else if isCodexProvider(a, "") {
			add("model", fileServiceTierModel(a, model))
			own, _ := a.Metadata[TierPolicyField].(string)
			add("credential", own)
		}
	}
	if cfg != nil {
		add("priority", configuredPriorityTier(cfg, d.Priority))
		add("global", cfg.Routing.ServiceTierPolicy)
	}
	return d
}
