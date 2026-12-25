// Package registry provides model definitions and lookup helpers for various AI providers.
// Static model metadata is loaded from the embedded models.json file and can be refreshed from network.
package registry

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/modelcatalog"
)

const (
	codexSparkModelID               = "gpt-5.3-codex-spark"
	xaiBuiltinImageModelID          = "grok-imagine-image"
	xaiBuiltinImageQualityModelID   = "grok-imagine-image-quality"
	xaiBuiltinVideoModelID          = "grok-imagine-video"
	xaiBuiltinVideo15PreviewModelID = "grok-imagine-video-1.5-preview"
)

// staticModelsJSON mirrors the top-level structure of models.json.
type staticModelsJSON struct {
	custom bool
	modelcatalog.CodexPlans[ModelInfo, *ModelInfo]
	GoogleUltra []*ModelInfo `json:"google-ultra"`
	Claude      []*ModelInfo `json:"claude"`
	Gemini      []*ModelInfo `json:"gemini"`
	Vertex      []*ModelInfo `json:"vertex"`
	AIStudio    []*ModelInfo `json:"aistudio"`
	Copilot     []*ModelInfo `json:"copilot"`
	Meta        []*ModelInfo `json:"meta"`
	Kimi        []*ModelInfo `json:"kimi"`
	Antigravity []*ModelInfo `json:"antigravity"`
	XAI         []*ModelInfo `json:"xai"`
}

// CodexEffortFields resolves the original slug before alias and prefix expansion.
func (m *ModelInfo) CodexEffortFields() (string, *bool) {
	if m.codexEffortFixed {
		return "", nil
	}
	id := m.UpstreamID
	if strings.TrimSpace(id) == "" {
		id = m.ID
	}
	return id, &m.SupportConfigurationUpdate
}

// GetClaudeModels returns the standard Claude model definitions.
func GetClaudeModels() []*ModelInfo {
	return cloneModelInfos(getModels().Claude)
}

// GetGeminiModels returns the standard Gemini model definitions.
func GetGeminiModels() []*ModelInfo {
	return cloneModelInfos(getModels().Gemini)
}

// GetGeminiVertexModels returns Gemini model definitions for Vertex AI.
func GetGeminiVertexModels() []*ModelInfo {
	return cloneModelInfos(getModels().Vertex)
}

// GetAIStudioModels returns model definitions for AI Studio.
func GetAIStudioModels() []*ModelInfo {
	return cloneModelInfos(getModels().AIStudio)
}

// GetCodexFreeModels returns model definitions for the Codex free plan tier.
func GetCodexFreeModels() []*ModelInfo {
	return cloneModelInfos(getModels().CodexFree)
}

// GetCodexTeamModels returns model definitions for the Codex team plan tier.
func GetCodexTeamModels() []*ModelInfo {
	return cloneModelInfos(getModels().CodexTeam)
}

// GetCodexPlusModels returns model definitions for the Codex plus plan tier.
func GetCodexPlusModels() []*ModelInfo {
	return filterModelInfos(cloneModelInfos(getModels().CodexPlus), codexSparkModelID)
}

// GetCodexProModels returns model definitions for the Codex pro plan tier.
func GetCodexProModels() []*ModelInfo {
	return cloneModelInfos(getModels().CodexPro)
}

// GetKimiModels returns the standard Kimi (Moonshot AI) model definitions.
func GetKimiModels() []*ModelInfo {
	return cloneModelInfos(getModels().Kimi)
}

// GetAntigravityModels returns the standard Antigravity model definitions.
func GetAntigravityModels() []*ModelInfo {
	return cloneModelInfos(getModels().Antigravity)
}

// GetXAIModels returns the standard xAI Grok model definitions.
func GetXAIModels() []*ModelInfo {
	return WithXAIBuiltins(cloneModelInfos(getModels().XAI))
}

// WithXAIBuiltins injects hard-coded xAI image/video model definitions that should
// not depend on remote models.json updates.
func WithXAIBuiltins(models []*ModelInfo) []*ModelInfo {
	return upsertModelInfos(models, xaiBuiltinImageModelInfo(), xaiBuiltinImageQualityModelInfo(), xaiBuiltinVideoModelInfo(), xaiBuiltinVideo15PreviewModelInfo(),
		xaiExtraModel("grok-imagine-video-1.5", "Grok Imagine Video 1.5", "video"),
		xaiExtraModel("grok-imagine-video-1.5-lite", "Grok Imagine Video 1.5 Lite", "video"), xaiExtraModel("grok-imagine-image-2.0", "Grok Imagine Image 2.0", "image"), xaiExtraModel("grok-tts", "Grok TTS", "audio"), xaiExtraModel("grok-voice-tts-1.0", "Grok Voice TTS 1.0", "audio"))
}

func xaiBuiltinImageModelInfo() *ModelInfo {
	return &ModelInfo{
		ID:          xaiBuiltinImageModelID,
		Object:      "model",
		Created:     1735689600, // 2025-01-01
		OwnedBy:     "xai",
		Type:        "xai",
		DisplayName: "Grok Imagine Image",
		Name:        xaiBuiltinImageModelID,
		Description: "xAI Grok image generation model.",
	}
}

func xaiBuiltinImageQualityModelInfo() *ModelInfo {
	return &ModelInfo{
		ID:          xaiBuiltinImageQualityModelID,
		Object:      "model",
		Created:     1735689600, // 2025-01-01
		OwnedBy:     "xai",
		Type:        "xai",
		DisplayName: "Grok Imagine Image Quality",
		Name:        xaiBuiltinImageQualityModelID,
		Description: "xAI Grok higher-fidelity image model; scheduled retirement on 2026-11-02. Use grok-imagine-image-2.0 with quality medium for migration.",
	}
}

func xaiBuiltinVideoModelInfo() *ModelInfo {
	return &ModelInfo{
		ID:          xaiBuiltinVideoModelID,
		Object:      "model",
		Created:     1735689600, // 2025-01-01
		OwnedBy:     "xai",
		Type:        "xai",
		DisplayName: "Grok Imagine Video",
		Name:        xaiBuiltinVideoModelID,
		Description: "xAI Grok video generation model.",
	}
}

func xaiBuiltinVideo15PreviewModelInfo() *ModelInfo {
	return &ModelInfo{
		ID:          xaiBuiltinVideo15PreviewModelID,
		Object:      "model",
		Created:     1735689600, // 2025-01-01
		OwnedBy:     "xai",
		Type:        "xai",
		DisplayName: "Grok Imagine Video 1.5 Preview",
		Name:        xaiBuiltinVideo15PreviewModelID,
		Description: "xAI Grok preview video generation model.",
	}
}

func upsertModelInfos(models []*ModelInfo, extras ...*ModelInfo) []*ModelInfo {
	if len(extras) == 0 {
		return models
	}

	extraIDs := make(map[string]struct{}, len(extras))
	extraList := make([]*ModelInfo, 0, len(extras))
	for _, extra := range extras {
		if extra == nil {
			continue
		}
		id := strings.TrimSpace(extra.ID)
		if id == "" {
			continue
		}
		key := strings.ToLower(id)
		if _, exists := extraIDs[key]; exists {
			continue
		}
		extraIDs[key] = struct{}{}
		extraList = append(extraList, cloneModelInfo(extra))
	}

	if len(extraList) == 0 {
		return models
	}

	filtered := make([]*ModelInfo, 0, len(models)+len(extraList))
	for _, model := range models {
		if model == nil {
			continue
		}
		id := strings.TrimSpace(model.ID)
		if id == "" {
			continue
		}
		if _, exists := extraIDs[strings.ToLower(id)]; exists {
			continue
		}
		filtered = append(filtered, model)
	}

	filtered = append(filtered, extraList...)
	return filtered
}

// SnapshotCustomModels detaches host-owned definitions before a service can
// reuse them for several credentials. Keep the first declaration of each ID.
func SnapshotCustomModels(models []*ModelInfo) []*ModelInfo {
	out := upsertModelInfos(nil, models...)
	for _, model := range out {
		model.ID = strings.TrimSpace(model.ID)
	}
	return out
}

// cloneModelInfos returns a shallow copy of the slice with each element deep-cloned.
func cloneModelInfos(models []*ModelInfo) []*ModelInfo {
	if len(models) == 0 {
		return nil
	}
	out := make([]*ModelInfo, len(models))
	for i, m := range models {
		out[i] = cloneModelInfo(m)
	}
	return out
}

func filterModelInfos(models []*ModelInfo, excludedIDs ...string) []*ModelInfo {
	if len(models) == 0 || len(excludedIDs) == 0 {
		return models
	}
	excluded := make(map[string]struct{}, len(excludedIDs))
	for _, id := range excludedIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		excluded[id] = struct{}{}
	}
	if len(excluded) == 0 {
		return models
	}
	out := make([]*ModelInfo, 0, len(models))
	for _, model := range models {
		if model == nil {
			continue
		}
		if _, skip := excluded[strings.TrimSpace(model.ID)]; skip {
			continue
		}
		out = append(out, model)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// GetStaticModelDefinitionsByChannel returns static model definitions for a given channel/provider.
// It returns nil when the channel is unknown.
//
// Supported channels:
//   - claude
//   - gemini
//   - vertex
//   - aistudio
//   - codex
//   - kimi
//   - antigravity
//   - xai
func GetStaticModelDefinitionsByChannel(channel string) []*ModelInfo {
	key := strings.ToLower(strings.TrimSpace(channel))
	switch key {
	case "claude":
		return GetClaudeModels()
	case "google-ultra":
		return GetGoogleUltraModels()
	case "gemini", "gemini-interactions":
		return GetGeminiModels()
	case "vertex":
		return GetGeminiVertexModels()
	case "aistudio":
		return GetAIStudioModels()
	case "codex":
		return GetCodexProModels()
	case "copilot":
		models := GetCopilotModels()
		for _, m := range models {
			m.ID = "copilot/" + m.ID
		}
		return models
	case "devin":
		return DevinPublicModels()
	case "kimi":
		return GetKimiModels()
	case "antigravity":
		return GetAntigravityModels()
	case "meta":
		return GetMetaModels()
	case "xai", "x-ai", "grok":
		return GetXAIModels()
	default:
		return nil
	}
}

// LookupStaticModelInfo searches all static model definitions for a model by ID.
// Returns nil if no matching model is found.
func LookupStaticModelInfo(modelID string) *ModelInfo {
	return LookupStaticModelInfoForProvider(modelID, "")
}

// LookupStaticModelInfoForProvider prefers the selected channel's model when
// multiple providers share the same ID. Unknown channels retain legacy lookup.
func LookupStaticModelInfoForProvider(modelID, provider string) *ModelInfo {
	if modelID == "" {
		return nil
	}

	data := getModels()
	if provider != "" {
		for _, m := range data.modelsForLookup(provider) {
			if m != nil && m.ID == modelID {
				return cloneModelInfo(m)
			}
		}
		if !data.custom {
			if old := legacyModelMetadata(provider, modelID); old != nil {
				return old
			}
		}
	}
	allModels := [][]*ModelInfo{
		data.Claude,
		data.Gemini,
		data.Vertex,
		data.AIStudio,
		data.CodexPro,
		data.Kimi,
		data.Antigravity,
		data.XAI,
		data.ultraModels(),
	}
	for _, models := range allModels {
		for _, m := range models {
			if m != nil && m.ID == modelID {
				return cloneModelInfo(m)
			}
		}
	}

	// Old explicitly configured channels still need their token and modality metadata.
	if !data.custom && len(data.modelsForLookup(provider)) == 0 {
		for _, key := range []string{"codex", "antigravity", "vertex"} {
			if old := legacyModelMetadata(key, modelID); old != nil {
				return old
			}
		}
	}
	return nil
}

func xaiExtraModel(id, name, modality string) *ModelInfo {
	return &ModelInfo{ID: id, Object: "model", OwnedBy: "xai", Type: "xai", Name: id, DisplayName: name, SupportedInputModalities: []string{"text"}, SupportedOutputModalities: []string{modality}}
}

// The slices here are immutable. Clone just the selected model on hot paths.
func (data *staticModelsJSON) modelsForLookup(provider string) []*ModelInfo {
	switch provider {
	case "claude":
		return data.Claude
	case "google-ultra":
		return data.ultraModels()
	case "gemini", "gemini-interactions":
		return data.Gemini
	case "vertex", "vertex-compat":
		return data.Vertex
	case "aistudio":
		return data.AIStudio
	case "codex":
		return data.CodexPro
	case "antigravity":
		return data.Antigravity
	case "kimi":
		return data.Kimi
	case "xai", "x-ai", "grok":
		return data.XAI
	case "meta":
		return data.metaModels()
	case "copilot":
		return data.copilotModels()
	}
	return nil
}
