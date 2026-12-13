package auth

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// CodexImageCatalogIDs provides one image model list for both registration and routing previews.
func CodexImageCatalogIDs(cfg *config.Config) []string {
	if cfg == nil {
		return (config.ImagesConfig{}).ResolvedImageModels()
	}
	models := cfg.Images.ResolvedImageModels()
	models = append(models, EnabledNativeImageEndpointModels(cfg, "generations")...)
	models = append(models, EnabledNativeImageEndpointModels(cfg, "edits")...)
	return NormalizeCatalogIDs(models)
}

func EnabledNativeImageEndpointModels(cfg *config.Config, endpoint string) []string {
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

func NormalizeCatalogIDs(models []string) []string {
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
