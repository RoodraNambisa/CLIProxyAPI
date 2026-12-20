package config

import "strings"

const (
	defaultImageModel = "gpt-image-2"
	imageModel25      = "gpt-image-2.5"
	imageModel26      = "gpt-image-2.6"
)

type builtinImageModel struct {
	id              string
	nativeOnly      bool
	webUsageProfile string
	webGIF          bool
}

// Native endpoints include every entry. Tools and Web aliases share the remaining
// defaults after excluding native-only IDs. Web settings affect local processing only.
var builtinImageModels = [...]builtinImageModel{
	{id: defaultImageModel, webUsageProfile: defaultImageModel},
	{id: "gpt-image-1.5", nativeOnly: true},
	{id: imageModel25, webUsageProfile: imageModel25},
	{id: "gpt-image-2.5-flare", webUsageProfile: imageModel25},
	{id: "gpt-image-2.5-sunburst", webUsageProfile: imageModel25},
	{id: imageModel26, webUsageProfile: imageModel26, webGIF: true},
	{id: "gpt-image-2.6-flare", webUsageProfile: imageModel26, webGIF: true},
	{id: "gpt-image-2.6-sunburst", webUsageProfile: imageModel26, webGIF: true},
}

func lookupBuiltinImageModel(id string) builtinImageModel {
	id = strings.ToLower(strings.TrimSpace(id))
	for _, model := range builtinImageModels {
		if model.id == id {
			return model
		}
	}
	return builtinImageModel{}
}

// IsBuiltinCodexImageModel matches exact catalog IDs independently of user allowlists.
func IsBuiltinCodexImageModel(id string) bool {
	return lookupBuiltinImageModel(id).id != ""
}

// DefaultCodexImageModels returns an independent list for each native Images endpoint.
func DefaultCodexImageModels() []string {
	models := make([]string, len(builtinImageModels))
	for i, model := range builtinImageModels {
		models[i] = model.id
	}
	return models
}

// ResolvedImageModel is the default for callers that omit the image model.
func (c ImagesConfig) ResolvedImageModel() string {
	if model := strings.TrimSpace(c.ImageModel); model != "" {
		return model
	}
	return defaultImageModel
}

func (c ImagesConfig) defaultImageModels() []string {
	if model := c.ResolvedImageModel(); model != defaultImageModel {
		return []string{model}
	}
	models := make([]string, 0, len(builtinImageModels))
	for _, model := range builtinImageModels {
		if !model.nativeOnly {
			models = append(models, model.id)
		}
	}
	return models
}

// ResolvedImageModels includes the default so legacy single-model configuration
// and requests without an explicit model remain routable.
func (c ImagesConfig) ResolvedImageModels() []string {
	models := normalizeStringList(c.ImageModels)
	if len(models) == 0 {
		return c.defaultImageModels()
	}
	return normalizeStringList(append([]string{c.ResolvedImageModel()}, models...))
}

// ResolvedChatGPTWebImageModels keeps legacy aliases only when the independent
// Web list is not configured. These names never select an upstream image engine.
func (c ImagesConfig) ResolvedChatGPTWebImageModels() []string {
	if models := normalizeStringList(c.ChatGPTWeb.ImageModels); len(models) > 0 {
		return models
	}
	return c.defaultImageModels()
}

// IsImageOnlyModel is used on every text request. Match the same lists as
// registration without building slices or maps on the request path. Recognize
// credential prefixes only on built-in IDs so custom names stay scoped.
func (c *ImagesConfig) IsImageOnlyModel(name string) bool {
	name = strings.TrimSpace(name)
	if name == "" {
		return false
	}
	tail := name[strings.LastIndexByte(name, '/')+1:]
	builtin := lookupBuiltinImageModel(tail)
	matches := func(candidate string) bool {
		return strings.EqualFold(candidate, name) || (builtin.id != "" && strings.EqualFold(candidate, tail))
	}
	inList := func(list []string, fallback bool) bool {
		for _, candidate := range list {
			candidate = strings.TrimSpace(candidate)
			if candidate == "" {
				continue
			}
			fallback = false
			if matches(candidate) {
				return true
			}
		}
		return fallback
	}

	model := c.ResolvedImageModel()
	toolDefault := model == defaultImageModel && builtin.id != "" && !builtin.nativeOnly
	if matches(model) || inList(c.ImageModels, toolDefault) || inList(c.ChatGPTWeb.ImageModels, toolDefault) {
		return true
	}
	return (c.Native.Generations.Enabled && inList(c.Native.Generations.Models, builtin.id != "")) ||
		(c.Native.Edits.Enabled && inList(c.Native.Edits.Models, builtin.id != ""))
}
