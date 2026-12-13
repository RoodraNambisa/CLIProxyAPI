package config

import (
	"maps"
	"slices"
)

// Keep the source (which may already serve readers) completely immutable.
func withoutChannelKeys(src *Config) *Config {
	if len(src.OpenAICompatibility) == 0 {
		return src
	}
	out := *src
	out.OpenAICompatibility = slices.Clone(src.OpenAICompatibility)
	for i := range out.OpenAICompatibility {
		out.OpenAICompatibility[i].APIKeyEntries = nil
	}
	return &out
}

func cloneChannelKeys(src []OpenAICompatibilityAPIKey) []OpenAICompatibilityAPIKey {
	keys := slices.Clone(src)
	for i := range keys {
		key := &keys[i]
		key.Priority = copyOptional(key.Priority)
		key.Weight = copyOptional(key.Weight)
		key.ServiceTierModels = maps.Clone(key.ServiceTierModels)
		if key.ConnectionPool != nil {
			pool := *key.ConnectionPool
			pool.Enabled = copyOptional(pool.Enabled)
			pool.MaxIdleConnsPerHost = copyOptional(pool.MaxIdleConnsPerHost)
			key.ConnectionPool = &pool
		}
		if key.Models == nil {
			continue
		}
		models := slices.Clone(*key.Models)
		for j := range models {
			model := &models[j]
			model.InputModalities = slices.Clone(model.InputModalities)
			if model.Thinking != nil {
				thinking := *model.Thinking
				thinking.Levels = slices.Clone(thinking.Levels)
				thinking.Modes = slices.Clone(thinking.Modes)
				model.Thinking = &thinking
			}
		}
		key.Models = &models
	}
	return keys
}
func copyOptional[T int | bool](p *T) *T {
	if p == nil {
		return nil
	}
	return new(*p)
}
