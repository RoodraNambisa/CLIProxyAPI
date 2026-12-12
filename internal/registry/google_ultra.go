package registry

var googleUltraDefaults = defaultGoogleUltraModels()

func (data *staticModelsJSON) ultraModels() []*ModelInfo {
	if len(data.GoogleUltra) > 0 {
		return data.GoogleUltra
	}
	return googleUltraDefaults
}

// GetGoogleUltraModels uses the bundled plan catalog when a remote catalog
// omits this provider. Per-user quota tokens cannot call models.list.
func GetGoogleUltraModels() []*ModelInfo { return cloneModelInfos(getModels().ultraModels()) }

func defaultGoogleUltraModels() []*ModelInfo {
	return []*ModelInfo{
		{
			ID:                  "gemini-4-hydrogen",
			Object:              "model",
			OwnedBy:             "google",
			Type:                "google-ultra",
			DisplayName:         "Gemini 4 Hydrogen",
			Name:                "models/gemini-4-hydrogen",
			Version:             "4.0",
			Description:         "Gemini 4 Hydrogen (Google AI Ultra plan)",
			ContextLength:       1048576,
			InputTokenLimit:     1048576,
			OutputTokenLimit:    65536,
			MaxCompletionTokens: 65536,
			Thinking: &ThinkingSupport{
				Min:            128,
				Max:            65535,
				DynamicAllowed: true,
				Levels:         []string{"low", "medium", "high", "xhigh"},
			},
			SupportedInputModalities:  []string{"text", "image", "audio", "video"},
			SupportedOutputModalities: []string{"text"},
		},
		{
			ID:                  "gemini-4-neon",
			Object:              "model",
			OwnedBy:             "google",
			Type:                "google-ultra",
			DisplayName:         "Gemini 4 Neon",
			Name:                "models/gemini-4-neon",
			Version:             "4.0",
			Description:         "Gemini 4 Neon (Google AI Ultra plan)",
			ContextLength:       1048576,
			InputTokenLimit:     1048576,
			OutputTokenLimit:    65536,
			MaxCompletionTokens: 65536,
			Thinking: &ThinkingSupport{
				Min:            128,
				Max:            65535,
				DynamicAllowed: true,
				Levels:         []string{"low", "medium", "high", "xhigh"},
			},
			SupportedInputModalities:  []string{"text", "image", "audio", "video"},
			SupportedOutputModalities: []string{"text"},
		},
		{
			ID:                  "gemini-4-carbon",
			Object:              "model",
			OwnedBy:             "google",
			Type:                "google-ultra",
			DisplayName:         "Gemini 4 Carbon",
			Name:                "models/gemini-4-carbon",
			Version:             "4.0",
			Description:         "Gemini 4 Carbon (Google AI Ultra plan)",
			ContextLength:       1048576,
			InputTokenLimit:     1048576,
			OutputTokenLimit:    65536,
			MaxCompletionTokens: 65536,
			Thinking: &ThinkingSupport{
				Min:            128,
				Max:            65535,
				DynamicAllowed: true,
				Levels:         []string{"low", "medium", "high"},
			},
			SupportedInputModalities:  []string{"text", "image", "audio", "video"},
			SupportedOutputModalities: []string{"text"},
		},
		{
			ID:                  "gemini-3.5-flash-lite",
			Object:              "model",
			OwnedBy:             "google",
			Type:                "google-ultra",
			DisplayName:         "Gemini 3.5 Flash Lite",
			Name:                "models/gemini-3.5-flash-lite",
			Version:             "3.5",
			Description:         "Gemini 3.5 Flash Lite (Google AI Ultra plan)",
			ContextLength:       1048576,
			InputTokenLimit:     1048576,
			OutputTokenLimit:    65536,
			MaxCompletionTokens: 65536,
			Thinking: &ThinkingSupport{
				Min:            128,
				Max:            32768,
				DynamicAllowed: true,
				Levels:         []string{"minimal", "low", "medium", "high"},
			},
			SupportedInputModalities:  []string{"text", "image", "audio", "video"},
			SupportedOutputModalities: []string{"text"},
		},
		{
			ID:                  "gemini-flash-lite-latest",
			Object:              "model",
			OwnedBy:             "google",
			Type:                "google-ultra",
			DisplayName:         "Gemini Flash-Lite Latest",
			Name:                "models/gemini-flash-lite-latest",
			Version:             "3.5",
			Description:         "Gemini Flash-Lite Latest (Google AI Ultra plan)",
			ContextLength:       1048576,
			InputTokenLimit:     1048576,
			OutputTokenLimit:    65536,
			MaxCompletionTokens: 65536,
			Thinking: &ThinkingSupport{
				Min:            128,
				Max:            32768,
				DynamicAllowed: true,
				Levels:         []string{"minimal", "low", "medium", "high"},
			},
			SupportedInputModalities:  []string{"text", "image", "audio", "video"},
			SupportedOutputModalities: []string{"text"},
		},
	}
}
