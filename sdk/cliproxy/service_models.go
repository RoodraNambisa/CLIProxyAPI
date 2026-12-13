package cliproxy

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func (s *Service) oauthExcludedModels(provider, authKind string) []string {
	cfg := s.cfg
	if cfg == nil {
		return nil
	}
	authKindKey := strings.ToLower(strings.TrimSpace(authKind))
	providerKey := strings.ToLower(strings.TrimSpace(provider))
	if authKindKey == "apikey" {
		return nil
	}
	return cfg.OAuthExcludedModels[providerKey]
}

func removeCodexCustomModelOverrides(models []*ModelInfo, cfg *config.Config) []*ModelInfo {
	if len(models) == 0 || cfg == nil || len(cfg.CodexCustomModels) == 0 {
		return models
	}
	overrides := make(map[string]struct{}, len(cfg.CodexCustomModels))
	for _, entry := range cfg.CodexCustomModels {
		id := strings.ToLower(strings.TrimSpace(entry.ID))
		if id != "" {
			overrides[id] = struct{}{}
		}
	}
	if len(overrides) == 0 {
		return models
	}
	out := make([]*ModelInfo, 0, len(models))
	for _, model := range models {
		if model == nil {
			continue
		}
		id := strings.ToLower(strings.TrimSpace(model.ID))
		if _, overridden := overrides[id]; overridden {
			continue
		}
		out = append(out, model)
	}
	return out
}

func codexCustomModelAllowsPlan(entry config.CodexCustomModel, planType string) bool {
	planType = strings.ToLower(strings.TrimSpace(planType))
	for _, group := range entry.Groups {
		if strings.EqualFold(strings.TrimSpace(group), planType) {
			return true
		}
	}
	return false
}

func codexCustomModelInfo(entry config.CodexCustomModel) *ModelInfo {
	modelID := strings.TrimSpace(entry.ID)
	if modelID == "" {
		return nil
	}
	displayName := strings.TrimSpace(entry.DisplayName)
	if displayName == "" {
		displayName = modelID
	}
	return &ModelInfo{
		ID:                  modelID,
		Object:              "model",
		Created:             1704067200, // 2024-01-01
		OwnedBy:             "openai",
		Type:                "openai",
		DisplayName:         displayName,
		Version:             modelID,
		SupportedParameters: []string{"tools"},
		Thinking:            &registry.ThinkingSupport{Levels: []string{"low", "medium", "high", "xhigh"}},
	}
}

func codexCustomModelsSignature(cfg *config.Config) string {
	if cfg == nil || len(cfg.CodexCustomModels) == 0 {
		return ""
	}
	var b strings.Builder
	for _, entry := range cfg.CodexCustomModels {
		id := strings.TrimSpace(entry.ID)
		if id == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte('|')
		}
		b.WriteString(strings.ToLower(id))
		b.WriteByte(':')
		b.WriteString(strings.TrimSpace(entry.DisplayName))
		b.WriteByte(':')
		for i, group := range entry.Groups {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strings.ToLower(strings.TrimSpace(group)))
		}
	}
	return b.String()
}

func upsertModelInfos(models []*ModelInfo, extras []*ModelInfo) []*ModelInfo {
	for _, extra := range extras {
		models = upsertModelInfo(models, extra)
	}
	return models
}

func upsertModelInfo(models []*ModelInfo, extra *ModelInfo) []*ModelInfo {
	if extra == nil {
		return models
	}
	extraID := strings.TrimSpace(extra.ID)
	if extraID == "" {
		return models
	}
	out := make([]*ModelInfo, 0, len(models)+1)
	for _, model := range models {
		if model == nil {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(model.ID), extraID) {
			continue
		}
		out = append(out, model)
	}
	out = append(out, extra)
	return out
}

func applyExcludedModels(models []*ModelInfo, excluded []string) []*ModelInfo {
	if len(models) == 0 || len(excluded) == 0 {
		return models
	}

	patterns := make([]string, 0, len(excluded))
	for _, item := range excluded {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			patterns = append(patterns, strings.ToLower(trimmed))
		}
	}
	if len(patterns) == 0 {
		return models
	}

	filtered := make([]*ModelInfo, 0, len(models))
	for _, model := range models {
		if model == nil {
			continue
		}
		modelID := strings.ToLower(strings.TrimSpace(model.ID))
		blocked := false
		for _, pattern := range patterns {
			if matchWildcard(pattern, modelID) {
				blocked = true
				break
			}
		}
		if !blocked {
			filtered = append(filtered, model)
		}
	}
	return filtered
}

func applyAuthModelExclusions(cfg *config.Config, auth *coreauth.Auth, provider string, models []*ModelInfo) []*ModelInfo {
	if auth == nil || len(models) == 0 {
		return models
	}
	disableImages := coreauth.AuthDisablesImageGeneration(cfg, auth, provider)
	if !disableImages && (cfg == nil || len(cfg.AuthModelExclusions) == 0) {
		return models
	}
	if cfg == nil {
		cfg = &config.Config{}
	}
	blocked := make(map[string]struct{})
	var imageIDs map[string]struct{}
	if disableImages {
		imageIDs = make(map[string]struct{})
		for _, modelID := range configuredCodexImageModels(cfg) {
			modelID = strings.ToLower(strings.TrimSpace(modelID))
			if modelID != "" {
				blocked[modelID] = struct{}{}
				imageIDs[modelID] = struct{}{}
			}
		}
	}
	allowOnly := false
	allowed := make(map[string]struct{})
	for _, rule := range cfg.AuthModelExclusions {
		if !coreauth.AuthModelExclusionRuleMatches(rule, auth, provider) {
			continue
		}
		allMode, ruleBlocked, ruleAllowed := parseAuthModelExclusionModels(rule.Models)
		if allMode {
			allowOnly = true
			for _, modelID := range ruleAllowed {
				allowed[modelID] = struct{}{}
			}
			continue
		}
		for _, modelID := range ruleBlocked {
			if modelID != "" {
				blocked[modelID] = struct{}{}
			}
		}
	}
	if !allowOnly && len(blocked) == 0 {
		return models
	}
	out := make([]*ModelInfo, 0, len(models))
	for _, model := range models {
		if model == nil {
			continue
		}
		modelID := strings.ToLower(strings.TrimSpace(model.ID))
		if allowOnly {
			if _, keep := allowed[modelID]; !keep {
				continue
			}
		}
		// Both API aliases and OAuth forks retain the original model ID.
		if disableImages && model.UpstreamID != "" {
			if _, skip := imageIDs[strings.ToLower(strings.TrimSpace(model.UpstreamID))]; skip {
				continue
			}
		}
		if _, skip := blocked[modelID]; skip {
			continue
		}
		out = append(out, model)
	}
	return out
}

func parseAuthModelExclusionModels(models []string) (bool, []string, []string) {
	return coreauth.ParseAuthModelExclusionModels(models)
}

func applyModelPrefixes(models []*ModelInfo, prefix string, forceModelPrefix bool) []*ModelInfo {
	trimmedPrefix := strings.TrimSpace(prefix)
	if trimmedPrefix == "" || len(models) == 0 {
		return models
	}

	out := make([]*ModelInfo, 0, len(models)*2)
	seen := make(map[string]struct{}, len(models)*2)

	addModel := func(model *ModelInfo) {
		if model == nil {
			return
		}
		id := strings.TrimSpace(model.ID)
		if id == "" {
			return
		}
		if _, exists := seen[id]; exists {
			return
		}
		seen[id] = struct{}{}
		out = append(out, model)
	}

	for _, model := range models {
		if model == nil {
			continue
		}
		baseID := strings.TrimSpace(model.ID)
		if baseID == "" {
			continue
		}
		if !forceModelPrefix || trimmedPrefix == baseID {
			addModel(model)
		}
		clone := *model
		clone.ID = trimmedPrefix + "/" + baseID
		clone.UpstreamID = modelInfoUpstreamID(model)
		addModel(&clone)
	}
	return out
}

func modelInfoUpstreamID(model *ModelInfo) string {
	if model == nil {
		return ""
	}
	if upstreamID := strings.TrimSpace(model.UpstreamID); upstreamID != "" {
		return upstreamID
	}
	return strings.TrimSpace(model.ID)
}

// matchWildcard performs case-insensitive wildcard matching where '*' matches any substring.
func matchWildcard(pattern, value string) bool { return coreauth.MatchModelWildcard(pattern, value) }
