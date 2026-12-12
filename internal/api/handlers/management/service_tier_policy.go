package management

import (
	"encoding/json"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Absent fields are preserved. Null clears the specific override. The model
// map is replaced atomically so removing one entry really restores inheritance.
type tierPatch struct {
	Policy json.RawMessage `json:"service-tier-policy"`
	Models json.RawMessage `json:"service-tier-models"`
}

func (p tierPatch) set() bool { return p.Policy != nil || p.Models != nil }
func (p tierPatch) merge(target *config.ServiceTierSettings) error {
	s := *target
	if p.Policy != nil {
		s.ServiceTierPolicy = ""
		if err := json.Unmarshal(p.Policy, &s.ServiceTierPolicy); err != nil {
			return err
		}
		if s.ServiceTierPolicy == "inherit" {
			s.ServiceTierPolicy = ""
		}
	}
	if p.Models != nil {
		s.ServiceTierModels = nil
		if err := json.Unmarshal(p.Models, &s.ServiceTierModels); err != nil {
			return err
		}
	}
	if err := s.Validate(); err != nil {
		return err
	}
	*target = s
	return nil
}

func (p tierPatch) apply(a *coreauth.Auth) {
	if !p.set() {
		return
	}
	var s config.ServiceTierSettings
	if p.merge(&s) != nil {
		return
	}
	if p.Policy != nil {
		delete(a.Metadata, coreauth.TierPolicyField)
		if s.ServiceTierPolicy != "" {
			a.Metadata[coreauth.TierPolicyField] = s.ServiceTierPolicy
		}
	}
	if p.Models != nil {
		delete(a.Metadata, coreauth.TierModelsField)
		if len(s.ServiceTierModels) > 0 {
			models := make(map[string]any, len(s.ServiceTierModels))
			for model, v := range s.ServiceTierModels {
				models[model] = v
			}
			a.Metadata[coreauth.TierModelsField] = models
		}
	}
}

func applyServiceTierSummary(entry gin.H, a *coreauth.Auth) {
	if a == nil {
		return
	}
	policy := a.Attributes["config_tier_policy"]
	count, _ := strconv.Atoi(a.Attributes["config_tier_models_count"])
	if a.Attributes["config_id"] == "" {
		if a.Provider != "codex" {
			return
		}
		policy, _ = a.Metadata[coreauth.TierPolicyField].(string)
		switch models := a.Metadata[coreauth.TierModelsField].(type) {
		case map[string]any:
			count = len(models)
		case map[string]string:
			count = len(models)
		}
	}
	if config.ExplicitServiceTierPolicy(policy) {
		entry["service_tier_policy"] = policy
	}
	if count > 0 {
		entry["service_tier_models_count"] = count
	}
}
