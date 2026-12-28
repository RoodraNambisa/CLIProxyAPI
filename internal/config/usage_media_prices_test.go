package config

import (
	"encoding/json"
	"maps"
	"testing"
)

func TestDefaultUsageMediaPrices(t *testing.T) {
	if UsageMediaPricesAsOf != "2026-12-28" {
		t.Errorf("UsageMediaPricesAsOf = %q, want 2026-12-28", UsageMediaPricesAsOf)
	}

	prices := DefaultUsageMediaPrices()
	check := func(want UsageMediaPrice, ids ...string) {
		t.Helper()
		for _, id := range ids {
			if got, ok := prices[id]; !ok || got != want {
				t.Errorf("%s: got %+v (present=%t), want %+v", id, got, ok, want)
			}
			delete(prices, id)
		}
	}

	check(UsageMediaPrice{
		Kind: "image", TextInput: 5, CachedText: 1.25,
		ImageInput: 10, CachedImage: 2.50, ImageOutput: 40,
	}, "gpt-image-1")
	check(UsageMediaPrice{
		Kind: "image", TextInput: 5, CachedText: 1.25, TextOutput: 10,
		ImageInput: 8, CachedImage: 2, ImageOutput: 32,
	}, "gpt-image-1.5")
	check(UsageMediaPrice{
		Kind: "image", TextInput: 2, CachedText: 0.20,
		ImageInput: 2.50, CachedImage: 0.25, ImageOutput: 8,
	}, "gpt-image-1-mini")
	check(UsageMediaPrice{
		Kind: "image", TextInput: 5, CachedText: 1.25,
		ImageInput: 8, CachedImage: 2, ImageOutput: 30,
	}, "gpt-image-2", "gpt-image-2.5-flare", "gpt-image-2.5-sunburst",
		"gpt-image-2.6-flare", "gpt-image-2.6-sunburst")
	check(UsageMediaPrice{
		Kind: "image", Reference: true, TextInput: 5, CachedText: 1.25,
		ImageInput: 8, CachedImage: 2, ImageOutput: 30,
	}, "gpt-image-2.5", "gpt-image-2.6")

	check(UsageMediaPrice{
		Kind: "realtime", TextInput: 4, CachedText: 0.40, TextOutput: 16,
		ImageInput: 5, CachedImage: 0.50, AudioInput: 32, CachedAudio: 0.40, AudioOutput: 64,
	}, "gpt-realtime", "gpt-realtime-2025-08-28", "gpt-realtime-1.5")
	check(UsageMediaPrice{
		Kind: "realtime", TextInput: 4, CachedText: 0.40, TextOutput: 24,
		ImageInput: 5, CachedImage: 0.50, AudioInput: 32, CachedAudio: 0.40, AudioOutput: 64,
	}, "gpt-realtime-2", "gpt-realtime-2.1")
	check(UsageMediaPrice{
		Kind: "realtime", TextInput: 0.60, CachedText: 0.06, TextOutput: 2.40,
		ImageInput: 0.80, CachedImage: 0.08, AudioInput: 10, CachedAudio: 0.30, AudioOutput: 20,
	}, "gpt-realtime-mini", "gpt-realtime-mini-2025-12-15", "gpt-realtime-2.1-mini")

	check(UsageMediaPrice{
		Kind: "live", Active: 0.05, Standby: 0.02, MinimumSeconds: 15,
	}, "gpt-live-1", "gpt-live-1.1")
	check(UsageMediaPrice{
		Kind: "live", Active: 0.05, Standby: 0.02, Video: 0.07, MinimumSeconds: 15,
	}, "gpt-live-1.2")
	check(UsageMediaPrice{
		Kind: "live", Reference: true, Active: 0.05, Standby: 0.02,
	}, "gpt-live-1-codex", "gpt-live-1.1-codex")
	check(UsageMediaPrice{
		Kind: "live", Reference: true, Active: 0.05, Standby: 0.02, Video: 0.07,
	}, "gpt-live-1.2-codex")

	check(UsageMediaPrice{Kind: "speech", Active: 0.0045}, "gpt-transcribe")
	check(UsageMediaPrice{Kind: "speech", Active: 0.006}, "whisper-1")
	check(UsageMediaPrice{Kind: "audio", AudioInput: 6, TextInput: 2.50, TextOutput: 10}, "gpt-4o-transcribe", "gpt-4o-transcribe-diarize")
	check(UsageMediaPrice{Kind: "audio", AudioInput: 3, TextInput: 1.25, TextOutput: 5}, "gpt-4o-mini-transcribe", "gpt-4o-mini-transcribe-2025-03-20", "gpt-4o-mini-transcribe-2025-12-15")
	check(UsageMediaPrice{Kind: "audio", TextInput: 0.6, AudioOutput: 12}, "gpt-4o-mini-tts", "gpt-4o-mini-tts-2025-03-20", "gpt-4o-mini-tts-2025-12-15")
	check(UsageMediaPrice{Kind: "audio", CharacterInput: 15}, "tts-1")
	check(UsageMediaPrice{Kind: "audio", CharacterInput: 30}, "tts-1-hd")
	check(UsageMediaPrice{Kind: "speech", Active: 0.017}, "gpt-live-transcribe", "gpt-realtime-whisper")
	check(UsageMediaPrice{Kind: "speech", Active: 0.034}, "gpt-realtime-translate")
	for id := range prices {
		t.Errorf("unexpected media price for %q", id)
	}
}

func TestDefaultUsageMediaPricesIndependentMaps(t *testing.T) {
	first := DefaultUsageMediaPrices()
	second := DefaultUsageMediaPrices()
	want := maps.Clone(first)
	delete(first, "gpt-image-2")
	first["gpt-live-1.2"] = UsageMediaPrice{Active: 99}
	first["custom"] = UsageMediaPrice{Kind: "image"}
	if !maps.Equal(second, want) || !maps.Equal(DefaultUsageMediaPrices(), want) {
		t.Fatal("modifying one media price map changed another result")
	}
}

func TestUsageMediaPriceJSON(t *testing.T) {
	data, err := json.Marshal(UsageMediaPrice{
		Kind: "realtime", TextInput: 1, CachedText: 2, TextOutput: 3,
		ImageInput: 4, CachedImage: 5, ImageOutput: 6,
		AudioInput: 7, CachedAudio: 8, AudioOutput: 9,
		Active: 10, Standby: 11, Video: 12,
	})
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"kind": "realtime", "reference": false,
		"text_input": 1.0, "cached_text": 2.0, "text_output": 3.0,
		"image_input": 4.0, "cached_image": 5.0, "image_output": 6.0,
		"audio_input": 7.0, "cached_audio": 8.0, "audio_output": 9.0,
		"active": 10.0, "standby": 11.0, "video": 12.0, "minimum_seconds": 0.0,
	}
	if !maps.Equal(got, want) {
		t.Errorf("unexpected media price JSON: %s", data)
	}
}
