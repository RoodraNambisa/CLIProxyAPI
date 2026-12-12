package registry

import (
	_ "embed"
	"encoding/json"
	"sync"
)

// Older remote catalogs omit Copilot. Keep their other sections usable.
//
//go:embed models/copilot.json
var copilotPresets []byte

var embeddedCopilotModels = sync.OnceValue(func() []*ModelInfo {
	var models []*ModelInfo
	if err := json.Unmarshal(copilotPresets, &models); err != nil {
		return nil
	}
	return models
})

func copilotModels() []*ModelInfo {
	if models := getModels().Copilot; len(models) > 0 {
		return models
	}
	return embeddedCopilotModels()
}

func GetCopilotModels() []*ModelInfo { return cloneModelInfos(copilotModels()) }

func LookupCopilotModel(id string) *ModelInfo {
	for _, m := range copilotModels() {
		if m != nil && m.ID == id {
			return cloneModelInfo(m)
		}
	}
	return nil
}
