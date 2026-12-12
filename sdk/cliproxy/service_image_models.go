package cliproxy

import (
	"strconv"
	"strings"

	internalcodex "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func codexPlanTypeForRegistration(auth *coreauth.Auth) string {
	planType := ""
	if auth != nil && auth.Attributes != nil {
		planType = strings.ToLower(strings.TrimSpace(auth.Attributes["plan_type"]))
	}
	if planType == "" && auth != nil {
		planType = strings.ToLower(strings.TrimSpace(internalcodex.EffectivePlanType(auth.Metadata)))
	}
	switch planType {
	case "plus", "free", "team", "business", "go":
		return planType
	case "pro":
		return "pro"
	default:
		return "pro"
	}
}

func codexModelsForPlan(planType string) []*ModelInfo {
	switch strings.ToLower(strings.TrimSpace(planType)) {
	case "plus":
		return registry.GetCodexPlusModels()
	case "free":
		return registry.GetCodexFreeModels()
	case "team", "business", "go":
		return registry.GetCodexTeamModels()
	default:
		return registry.GetCodexProModels()
	}
}

func codexPlanAllowsImageModel(planType string) bool {
	switch strings.ToLower(strings.TrimSpace(planType)) {
	case "plus", "pro", "team", "business", "go":
		return true
	case "free":
		return false
	default:
		return false
	}
}

func configuredImagesImageModel(cfg *config.Config) string {
	if cfg == nil {
		return "gpt-image-2"
	}
	modelID := strings.TrimSpace(cfg.Images.ImageModel)
	if modelID == "" {
		return "gpt-image-2"
	}
	return modelID
}

func configuredImagesImageModels(cfg *config.Config) []string {
	if cfg == nil {
		return (config.ImagesConfig{}).ResolvedImageModels()
	}
	return cfg.Images.ResolvedImageModels()
}

func configuredChatGPTWebImageModels(cfg *config.Config) []string {
	if cfg == nil {
		return (config.ImagesConfig{}).ResolvedChatGPTWebImageModels()
	}
	return cfg.Images.ResolvedChatGPTWebImageModels()
}

func shouldRefreshCodexRegistrations(previousCfg, nextCfg *config.Config) bool {
	if codexLiveEnabled(previousCfg) != codexLiveEnabled(nextCfg) {
		return true
	}
	if configuredImagesImageModel(previousCfg) != configuredImagesImageModel(nextCfg) {
		return true
	}
	if strings.Join(configuredImagesImageModels(previousCfg), "\x00") != strings.Join(configuredImagesImageModels(nextCfg), "\x00") {
		return true
	}
	if configuredNativeImageModelsSignature(previousCfg) != configuredNativeImageModelsSignature(nextCfg) {
		return true
	}
	if freePlanImageModelEnabled(previousCfg) != freePlanImageModelEnabled(nextCfg) {
		return true
	}
	return codexCustomModelsSignature(previousCfg) != codexCustomModelsSignature(nextCfg)
}

func shouldRefreshChatGPTWebRegistrations(previousCfg, nextCfg *config.Config) bool {
	return strings.Join(configuredChatGPTWebImageModels(previousCfg), "\x00") != strings.Join(configuredChatGPTWebImageModels(nextCfg), "\x00")
}

func codexLiveEnabled(cfg *config.Config) bool {
	return cfg != nil && cfg.Codex.LiveEnabled
}

func freePlanImageModelEnabled(cfg *config.Config) bool {
	if cfg == nil {
		return false
	}
	return cfg.Images.EnableFreePlanImageModel
}

func codexDynamicImageModelInfo(cfg *config.Config) *ModelInfo {
	modelID := configuredImagesImageModel(cfg)
	if modelID == "" {
		return nil
	}
	return codexImageModelInfo(modelID)
}

func codexDynamicImageModelInfos(cfg *config.Config) []*ModelInfo {
	modelIDs := configuredCodexImageModels(cfg)
	out := make([]*ModelInfo, 0, len(modelIDs))
	for _, modelID := range modelIDs {
		if info := codexImageModelInfo(modelID); info != nil {
			out = append(out, info)
		}
	}
	return out
}

func configuredCodexImageModels(cfg *config.Config) []string {
	models := configuredImagesImageModels(cfg)
	models = append(models, enabledNativeImageEndpointModels(cfg, "generations")...)
	models = append(models, enabledNativeImageEndpointModels(cfg, "edits")...)
	return normalizeModelIDs(models)
}

func enabledNativeImageEndpointModels(cfg *config.Config, endpoint string) []string {
	if cfg == nil {
		return nil
	}
	var endpointCfg config.NativeImageEndpointConfig
	switch endpoint {
	case "generations":
		endpointCfg = cfg.Images.Native.Generations
	case "edits":
		endpointCfg = cfg.Images.Native.Edits
	default:
		return nil
	}
	if !endpointCfg.Enabled {
		return nil
	}
	if len(endpointCfg.Models) == 0 {
		return config.DefaultCodexImageModels()
	}
	return endpointCfg.Models
}

func normalizeModelIDs(models []string) []string {
	if len(models) == 0 {
		return nil
	}
	out := make([]string, 0, len(models))
	seen := make(map[string]struct{}, len(models))
	for _, modelID := range models {
		modelID = strings.TrimSpace(modelID)
		if modelID == "" {
			continue
		}
		key := strings.ToLower(modelID)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, modelID)
	}
	return out
}

func configuredNativeImageModelsSignature(cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	return strings.Join(normalizeModelIDs(append(
		enabledNativeImageEndpointModels(cfg, "generations"),
		enabledNativeImageEndpointModels(cfg, "edits")...,
	)), "\x00")
}

func authModelExclusionsSignature(cfg *config.Config) string {
	if cfg == nil || len(cfg.AuthModelExclusions) == 0 {
		return ""
	}
	var b strings.Builder
	for _, rule := range cfg.AuthModelExclusions {
		if b.Len() > 0 {
			b.WriteByte('|')
		}
		b.WriteString(strings.Join(rule.Models, ","))
		b.WriteByte(':')
		b.WriteString(strings.Join(rule.Providers, ","))
		b.WriteByte(':')
		for i, priority := range rule.Priorities {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.Itoa(priority))
		}
		b.WriteByte(':')
		b.WriteString(strings.Join(rule.KeywordContains, ","))
		b.WriteByte(':')
		if rule.DisableImageGeneration {
			b.WriteString("disable-image-generation")
		}
		b.WriteByte(':')
		for i, priority := range rule.DisableImageGenerationPriorities {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(strconv.Itoa(priority))
		}
	}
	return b.String()
}

func codexImageModelInfo(modelID string) *ModelInfo {
	modelID = strings.TrimSpace(modelID)
	if modelID == "" {
		return nil
	}
	return &ModelInfo{
		ID:          modelID,
		Object:      "model",
		Created:     1704067200, // 2024-01-01
		OwnedBy:     "openai",
		Type:        "openai",
		DisplayName: modelID,
		Version:     modelID,
	}
}

func codexCustomModelInfosForPlan(cfg *config.Config, planType string) []*ModelInfo {
	if cfg == nil || len(cfg.CodexCustomModels) == 0 {
		return nil
	}
	planType = strings.ToLower(strings.TrimSpace(planType))
	out := make([]*ModelInfo, 0, len(cfg.CodexCustomModels))
	for i := range cfg.CodexCustomModels {
		entry := cfg.CodexCustomModels[i]
		if !codexCustomModelAllowsPlan(entry, planType) {
			continue
		}
		info := codexCustomModelInfo(entry)
		if info != nil {
			out = append(out, info)
		}
	}
	return out
}
