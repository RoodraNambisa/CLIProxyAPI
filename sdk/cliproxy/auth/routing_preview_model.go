package auth

import (
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
)

// acceptsModel uses the published membership for ordinary reads. A priority
// draft may change only the final credential exclusion stage, not the provider
// catalog, the API allowlist, upstream aliases, or the credential's prefix.
func (p *previewScope) acceptsModel(a *Auth, meta *scheduledAuthMeta, r *RoutingRow, model, selected string, moved bool) bool {
	known := meta.supportsModel(model)
	key := model
	if !known && selected != "" && selected != model && meta.supportsModel(selected) {
		known = true
		key = selected
	}
	if known && !moved {
		return true
	}
	upstream, wasFiltered := registry.GetGlobalRegistry().RoutingModelSource(a.ID, key)
	if !known && !wasFiltered && selected != "" && selected != key {
		if alt, ok := registry.GetGlobalRegistry().RoutingModelSource(a.ID, selected); ok {
			key, upstream, wasFiltered = selected, alt, true
		}
	}
	reason, rule := p.modelReason(a, key)
	if rule != 0 || reason == "excluded" && !wasFiltered && !known {
		r.Reason, r.Rule = reason, rule
		return false
	}
	base := strings.ToLower(strings.TrimSpace(rewriteModelForAuth(key, a)))
	if (p.images[base] || p.images[strings.ToLower(strings.TrimSpace(upstream))]) && AuthDisablesImageGeneration(p.cfg, a, a.Provider) {
		r.Reason = "image"
		for _, condition := range p.rules {
			item := condition.rule
			if item.DisableImageGeneration && authMatchesModelExclusionPriorities(a, item.DisableImageGenerationPriorities) && AuthModelExclusionRuleMatches(item, a, a.Provider) {
				r.Rule = condition.index
				break
			}
		}
		return false
	}
	if known || wasFiltered && moved {
		return true
	}
	if reason == "" || wasFiltered {
		reason = "model"
	}
	r.Reason = reason
	return false
}

// Keys sharing one immutable model slice resolve the same alias once per
// preview. Include its length for subslices; never share availability state.
type previewPoolKey struct {
	first *config.OpenAICompatibilityModel
	count int
	model string
}

func (p *previewScope) modelPool(a *Auth, requested string) []string {
	if requested == "" || !isOpenAICompatAPIKeyAuth(a) {
		return nil
	}
	models := openAICompatModels(p.cfg, a)
	if len(models) == 0 {
		return nil
	}
	key := previewPoolKey{&models[0], len(models), requested}
	if pool, ok := p.pools[key]; ok {
		return pool
	}
	if p.pools == nil {
		p.pools = make(map[previewPoolKey][]string)
	}
	pool := resolveModelAliasPoolFromConfigModels(requested, models)
	p.pools[key] = pool
	return pool
}

// A compatibility alias may represent several upstream models. Inspect the pool
// in configured order without advancing the executor's rotation offset.
func (p *previewScope) poolAvailable(a *Auth, meta *scheduledAuthMeta, r *RoutingRow, model, selected string) bool {
	if a.Attributes["compat_name"] == "" && !strings.EqualFold(a.Provider, "openai-compatibility") {
		return true
	}
	pool := p.modelPool(a, selected)
	if len(pool) == 0 {
		return true
	}
	var first time.Time
	for _, name := range pool {
		state := p.manager.stateModelForExecution(a, model, name, len(pool) > 1)
		blocked, _, next := isAuthBlockedForModelWithExpiry(a, state, p.AsOf, meta.accessTokenExpiresAt, meta.hasAccessTokenExpiry)
		if blocked {
			if !next.IsZero() && (first.IsZero() || next.Before(first)) {
				first = next
			}
			continue
		}
		tier, source := ResolveServiceTierPolicy(p.ctx, p.cfg, a, canonicalModelKey(name))
		if source == "" {
			source = "payload"
		}
		if r.ReadyModels == 0 {
			r.Tier, r.TierSource = tier, source
		} else if r.Tier != tier {
			r.Tier, r.TierSource = "", "pool"
		}
		r.ReadyModels++
	}
	r.Pool = len(pool)
	if r.ReadyModels > 0 {
		return true
	}
	r.Reason = "pool"
	if !first.IsZero() {
		r.RetryAt = first.UnixMilli()
	}
	return false
}
