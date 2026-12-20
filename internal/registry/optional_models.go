package registry

var optionalModels staticModelsJSON

func (data *staticModelsJSON) ultraModels() []*ModelInfo {
	if len(data.GoogleUltra) > 0 {
		return data.GoogleUltra
	}
	return optionalModels.GoogleUltra
}

func (data *staticModelsJSON) copilotModels() []*ModelInfo {
	if len(data.Copilot) > 0 {
		return data.Copilot
	}
	return optionalModels.Copilot
}

func (data *staticModelsJSON) metaModels() []*ModelInfo {
	if len(data.Meta) > 0 {
		return data.Meta
	}
	return optionalModels.Meta
}

// GetGoogleUltraModels falls back to the bundled plan for older catalogs.
func GetGoogleUltraModels() []*ModelInfo { return cloneModelInfos(getModels().ultraModels()) }
func GetMetaModels() []*ModelInfo        { return cloneModelInfos(getModels().metaModels()) }
