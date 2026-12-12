package config

import (
	"fmt"
	"strings"
)

const (
	TierAllowClient   = "allow-client"
	TierForceStandard = "force-standard"
	TierForceFast     = "force-fast"
	TierDefaultFast   = "default-fast"
)

// ServiceTierSettings is scoped to an upstream record, never to a downstream key.
type ServiceTierSettings struct {
	ServiceTierPolicy string            `yaml:"service-tier-policy,omitempty" json:"service-tier-policy,omitempty"`
	ServiceTierModels map[string]string `yaml:"service-tier-models,omitempty" json:"service-tier-models,omitempty"`
}

func ExplicitServiceTierPolicy(value string) bool {
	switch value {
	case TierAllowClient, TierForceStandard, TierForceFast, TierDefaultFast:
		return true
	}
	return false
}

func ValidServiceTierPolicy(value string) bool {
	return value == "" || value == "inherit" || ExplicitServiceTierPolicy(value)
}

func (s ServiceTierSettings) Validate() error {
	if !ValidServiceTierPolicy(s.ServiceTierPolicy) {
		return fmt.Errorf("invalid service-tier-policy")
	}
	for model, policy := range s.ServiceTierModels {
		if model == "" || len(model) > 256 || strings.ContainsAny(model, " \t\r\n\x00?*[]\\") || !ExplicitServiceTierPolicy(policy) {
			return fmt.Errorf("service-tier-models requires exact model IDs and explicit policies")
		}
	}
	return nil
}

func (r APICredentialRef) TierSettings() ServiceTierSettings {
	switch v := r.Value.(type) {
	case *CodexKey:
		if r.Kind == "codex" {
			return v.ServiceTierSettings
		}
	case *OpenAICompatibility:
		return v.ServiceTierSettings
	case *OpenAICompatibilityAPIKey:
		return v.ServiceTierSettings
	}
	return ServiceTierSettings{}
}
