package helps

import (
	"strconv"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

func reportedCount(v gjson.Result) *int64 {
	if v.Type != gjson.Number {
		return nil
	}
	n, err := strconv.ParseInt(v.Raw, 10, 64)
	if err != nil || n < 0 {
		return nil
	}
	return &n
}

func openAIModalities(node gjson.Result) usage.ModalityTokens {
	var m usage.ModalityTokens
	if !strings.Contains(node.Raw, "image_tokens") && !strings.Contains(node.Raw, "audio_tokens") && !strings.Contains(node.Raw, "text_tokens") {
		return m
	}
	// Prefer Responses details when both styles appear, including explicit zeros.
	for _, key := range []string{"prompt_tokens_details", "input_tokens_details"} {
		d := node.Get(key)
		if !d.IsObject() {
			continue
		}
		m.Overlay(usage.ModalityTokens{
			TextInputTokens:   reportedCount(d.Get("text_tokens")),
			ImageInputTokens:  reportedCount(firstInteractionsUsageNode(d, "image_tokens", "prompt_image_tokens")),
			AudioInputTokens:  reportedCount(d.Get("audio_tokens")),
			CachedTextTokens:  reportedCount(firstInteractionsUsageNode(d, "cached_text_tokens", "cached_prompt_text_tokens", "cached_tokens_details.text_tokens")),
			CachedImageTokens: reportedCount(firstInteractionsUsageNode(d, "cached_image_tokens", "cached_tokens_details.image_tokens")),
			CachedAudioTokens: reportedCount(firstInteractionsUsageNode(d, "cached_audio_tokens", "cached_tokens_details.audio_tokens")),
		})
	}
	for _, key := range []string{"completion_tokens_details", "output_tokens_details"} {
		d := node.Get(key)
		if !d.IsObject() {
			continue
		}
		m.Overlay(usage.ModalityTokens{TextOutputTokens: reportedCount(d.Get("text_tokens")), ImageOutputTokens: reportedCount(d.Get("image_tokens")), AudioOutputTokens: reportedCount(d.Get("audio_tokens"))})
	}
	return m
}

func geminiModalities(node gjson.Result) usage.ModalityTokens {
	var m usage.ModalityTokens
	if !strings.Contains(node.Raw, "modality") {
		return m
	}
	read := func(list gjson.Result, text, image, audio **int64) {
		if !list.IsArray() {
			return
		}
		list.ForEach(func(_, entry gjson.Result) bool {
			n := reportedCount(firstInteractionsUsageNode(entry, "tokenCount", "token_count"))
			if n == nil {
				return true
			}
			var dst **int64
			switch strings.ToUpper(entry.Get("modality").Str) {
			case "TEXT":
				dst = text
			case "IMAGE":
				dst = image
			case "AUDIO":
				dst = audio
			default:
				return true
			}
			if *dst != nil {
				*n = sumUsageTokens(**dst, *n)
			}
			*dst = n
			return true
		})
	}
	read(firstInteractionsUsageNode(node, "promptTokensDetails", "prompt_tokens_details"), &m.TextInputTokens, &m.ImageInputTokens, &m.AudioInputTokens)
	read(firstInteractionsUsageNode(node, "toolUsePromptTokensDetails", "tool_use_prompt_tokens_details"), &m.TextInputTokens, &m.ImageInputTokens, &m.AudioInputTokens)
	read(firstInteractionsUsageNode(node, "cacheTokensDetails", "cache_tokens_details"), &m.CachedTextTokens, &m.CachedImageTokens, &m.CachedAudioTokens)
	read(firstInteractionsUsageNode(node, "candidatesTokensDetails", "candidates_tokens_details"), &m.TextOutputTokens, &m.ImageOutputTokens, &m.AudioOutputTokens)
	return m
}
