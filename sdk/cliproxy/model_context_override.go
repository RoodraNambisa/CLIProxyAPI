package cliproxy

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
)

func applyConfiguredModelCatalogMetadata(info *ModelInfo, model modelEntry) {
	if info == nil {
		return
	}
	info.IsCompat = model.GetIsCompat()
	if declared, ok := any(model).(interface{ GetSupportConfigurationUpdate() bool }); ok {
		info.SupportConfigurationUpdate = declared.GetSupportConfigurationUpdate()
	}
	// Inherit the actual upstream model's catalog, never another alias/client.
	if upstream := registry.LookupStaticModelInfoForProvider(thinking.ParseSuffix(info.UpstreamID).ModelName, info.Type); upstream != nil {
		info.ContextLength = upstream.ContextLength
		if info.ContextLength <= 0 {
			info.ContextLength = upstream.InputTokenLimit
		}
		info.InputTokenLimit = upstream.InputTokenLimit
		if info.InputTokenLimit <= 0 {
			info.InputTokenLimit = upstream.ContextLength
		}
		// MaxCompletionTokens also controls executor defaults; only inherit the
		// catalog output limit here so request behavior remains unchanged.
		info.OutputTokenLimit = upstream.OutputTokenLimit
		if info.OutputTokenLimit <= 0 {
			info.OutputTokenLimit = upstream.MaxCompletionTokens
		}
		info.SupportedInputModalities = upstream.SupportedInputModalities
		info.SupportedOutputModalities = upstream.SupportedOutputModalities
		if info.Thinking == nil {
			info.Thinking = upstream.Thinking
		}
	}
	if declared, ok := model.(interface{ GetInputModalities() []string }); ok {
		if modalities := declared.GetInputModalities(); len(modalities) > 0 {
			info.SupportedInputModalities = modalities
		}
	}
	if limit := model.GetMaxContextLength(); limit > 0 {
		info.ContextLength = limit
		info.MaxContextLength = limit
	}
	if support := model.GetThinking(); support != nil {
		info.Thinking = config.NormalizeModelThinkingSupport(support)
		info.UserDefined = false
	}
}
