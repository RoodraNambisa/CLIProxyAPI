package registry

import (
	_ "embed"
	"encoding/json"
	"strings"
	"sync"
)

// Metadata from the last catalog that listed these IDs. Keep this out of
// current plan discovery, including when an older source is refreshed.
//
//go:embed legacy_models.json
var legacyModelsJSON []byte

var retiredModels = sync.OnceValue(func() map[string][]*ModelInfo {
	var entries map[string][]*ModelInfo
	if err := json.Unmarshal(legacyModelsJSON, &entries); err != nil {
		return nil
	}
	return entries
})

func legacyModelMetadata(provider, id string) *ModelInfo {
	for _, entry := range retiredModels()[provider] {
		if entry != nil && id == entry.ID {
			return cloneModelInfo(entry)
		}
	}
	return nil
}

// LegacyModelAlias returns a source only for explicitly configured aliases.
// A custom catalog remains authoritative, and historical plan limits still apply.
func LegacyModelAlias(provider, name, plan string) *ModelInfo {
	if getModels().custom {
		return nil
	}
	id := strings.ToLower(strings.TrimSpace(name))
	switch id {
	case codexSparkModelID:
		if plan != "pro" {
			return nil
		}
	case "gpt-5.4":
		if plan == "free" {
			return nil
		}
	}
	return legacyModelMetadata(provider, id)
}
