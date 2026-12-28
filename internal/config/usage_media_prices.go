package config

// UsageMediaPricesAsOf is the date of the built-in media price snapshot.
const UsageMediaPricesAsOf = "2026-12-28"

// UsageMediaPrice holds Standard rates for one image, realtime, speech, or live model.
// Reference marks a CPA alias that uses a related model's published rates.
// Token rates are USD per million tokens. Cached rates apply to cache reads.
type UsageMediaPrice struct {
	Kind        string  `json:"kind"`
	Reference   bool    `json:"reference"`
	TextInput   float64 `json:"text_input"`
	CachedText  float64 `json:"cached_text"`
	TextOutput  float64 `json:"text_output"`
	ImageInput  float64 `json:"image_input"`
	CachedImage float64 `json:"cached_image"`
	ImageOutput float64 `json:"image_output"`
	AudioInput  float64 `json:"audio_input"`
	CachedAudio float64 `json:"cached_audio"`
	AudioOutput float64 `json:"audio_output"`
	// Legacy speech synthesis uses USD per million input characters.
	CharacterInput float64 `json:"character_input,omitempty"`

	// Live and speech rates are USD per minute, billed per second. Video includes Active.
	Active  float64 `json:"active"`
	Standby float64 `json:"standby"`
	Video   float64 `json:"video"`

	// MinimumSeconds is the default project WebRTC initialization minimum.
	// These seconds count toward the running session's duration.
	MinimumSeconds float64 `json:"minimum_seconds"`
}

// DefaultUsageMediaPrices returns a fresh map keyed by exact lowercase model ID.
// Unlisted models have no default price. Standard rates exclude Batch and offers.
// https://developers.openai.com/api/docs/pricing.md
func DefaultUsageMediaPrices() map[string]UsageMediaPrice {
	// Image 2 and 2.5 cache rates apply only to the Responses image tool.
	// https://developers.openai.com/api/docs/guides/image-generation#cached-input-pricing
	image2 := UsageMediaPrice{
		Kind: "image", TextInput: 5, CachedText: 1.25,
		ImageInput: 8, CachedImage: 2, ImageOutput: 30,
	}
	// CPA also accepts bare family names. Both published variants share these rates.
	imageFamily := image2
	imageFamily.Reference = true

	realtime := UsageMediaPrice{
		Kind: "realtime", TextInput: 4, CachedText: 0.40, TextOutput: 16,
		ImageInput: 5, CachedImage: 0.50,
		AudioInput: 32, CachedAudio: 0.40, AudioOutput: 64,
	}
	realtime2 := realtime
	realtime2.TextOutput = 24
	realtimeMini := UsageMediaPrice{
		Kind: "realtime", TextInput: 0.60, CachedText: 0.06, TextOutput: 2.40,
		ImageInput: 0.80, CachedImage: 0.08,
		AudioInput: 10, CachedAudio: 0.30, AudioOutput: 20,
	}

	// https://developers.openai.com/api/docs/guides/voice-latency-cost?api=live#webrtc-initialization-charges
	live := UsageMediaPrice{Kind: "live", Active: 0.05, Standby: 0.02, MinimumSeconds: 15}
	live12 := live
	live12.Video = 0.07
	// Only project WebRTC sessions have a documented initialization minimum.
	codexLive := func(p UsageMediaPrice) UsageMediaPrice {
		p.Reference = true
		p.MinimumSeconds = 0
		return p
	}

	return map[string]UsageMediaPrice{
		// Historical Standard rates from the retired GPT Image 1 model pages.
		// https://developers.openai.com/api/docs/models/gpt-image-1
		// https://platform.openai.com/docs/models/gpt-image-1.5/
		// https://platform.openai.com/docs/models/gpt-image-1-mini/
		"gpt-image-1": {
			Kind: "image", TextInput: 5, CachedText: 1.25,
			ImageInput: 10, CachedImage: 2.50, ImageOutput: 40,
		},
		"gpt-image-1.5": {
			Kind: "image", TextInput: 5, CachedText: 1.25, TextOutput: 10,
			ImageInput: 8, CachedImage: 2, ImageOutput: 32,
		},
		"gpt-image-1-mini": {
			Kind: "image", TextInput: 2, CachedText: 0.20,
			ImageInput: 2.50, CachedImage: 0.25, ImageOutput: 8,
		},
		"gpt-image-2":            image2,
		"gpt-image-2.5":          imageFamily,
		"gpt-image-2.5-flare":    image2,
		"gpt-image-2.5-sunburst": image2,
		"gpt-image-2.6":          imageFamily,
		"gpt-image-2.6-flare":    image2,
		"gpt-image-2.6-sunburst": image2,

		// The dated IDs are OpenAI's default snapshots for Realtime and Realtime mini.
		"gpt-realtime":                 realtime,
		"gpt-realtime-2025-08-28":      realtime,
		"gpt-realtime-mini":            realtimeMini,
		"gpt-realtime-mini-2025-12-15": realtimeMini,
		"gpt-realtime-1.5":             realtime,
		"gpt-realtime-2":               realtime2,
		"gpt-realtime-2.1":             realtime2,
		"gpt-realtime-2.1-mini":        realtimeMini,

		"gpt-transcribe":                    {Kind: "speech", Active: 0.0045},
		"whisper-1":                         {Kind: "speech", Active: 0.006},
		"gpt-4o-transcribe":                 {Kind: "audio", AudioInput: 6, TextInput: 2.5, TextOutput: 10},
		"gpt-4o-transcribe-diarize":         {Kind: "audio", AudioInput: 6, TextInput: 2.5, TextOutput: 10},
		"gpt-4o-mini-transcribe":            {Kind: "audio", AudioInput: 3, TextInput: 1.25, TextOutput: 5},
		"gpt-4o-mini-transcribe-2025-12-15": {Kind: "audio", AudioInput: 3, TextInput: 1.25, TextOutput: 5},
		"gpt-4o-mini-transcribe-2025-03-20": {Kind: "audio", AudioInput: 3, TextInput: 1.25, TextOutput: 5},
		"tts-1":                             {Kind: "audio", CharacterInput: 15},
		"tts-1-hd":                          {Kind: "audio", CharacterInput: 30},
		"gpt-4o-mini-tts":                   {Kind: "audio", TextInput: 0.6, AudioOutput: 12},
		"gpt-4o-mini-tts-2025-03-20":        {Kind: "audio", TextInput: 0.6, AudioOutput: 12},
		"gpt-4o-mini-tts-2025-12-15":        {Kind: "audio", TextInput: 0.6, AudioOutput: 12},
		"gpt-live-transcribe":               {Kind: "speech", Active: 0.017},
		"gpt-realtime-whisper":              {Kind: "speech", Active: 0.017},
		"gpt-realtime-translate":            {Kind: "speech", Active: 0.034},
		"gpt-live-1":                        live,
		"gpt-live-1.1":                      live,
		"gpt-live-1.2":                      live12,
		"gpt-live-1-codex":                  codexLive(live),
		"gpt-live-1.1-codex":                codexLive(live),
		"gpt-live-1.2-codex":                codexLive(live12),
	}
}
