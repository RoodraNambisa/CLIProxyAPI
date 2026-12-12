package registry

import (
	_ "embed"
	"encoding/json"
	"sync"
)

//go:embed models/meta.json
var metaCatalog []byte

var embeddedMetaModels = sync.OnceValue(func() []*ModelInfo {
	var models []*ModelInfo
	if json.Unmarshal(metaCatalog, &models) != nil {
		return nil
	}
	return models
})

func GetMetaModels() []*ModelInfo {
	if m := getModels().Meta; len(m) > 0 {
		return cloneModelInfos(m)
	}
	return cloneModelInfos(embeddedMetaModels())
}
