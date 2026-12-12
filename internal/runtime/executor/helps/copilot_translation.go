package helps

import (
	"bytes"
	"context"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot/jsondoc"
	codexclaude "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/claude"
	codexgemini "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/gemini"
	codexchat "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/codex/openai/chat-completions"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// These are standard Responses conversions, not Codex wire defaults. Only a
// Copilot attempt selects them; SDK and plugin capability discovery stays unchanged.
var copilotResponses = func() *translator.Registry {
	r := translator.NewRegistry()
	for _, pair := range []struct {
		source  translator.Format
		request translator.RequestTransform
		stream  translator.ResponseStreamTransform
		flat    translator.ResponseNonStreamTransform
	}{
		{translator.FormatOpenAI, codexchat.ConvertOpenAIRequestToCodex, codexchat.ConvertCodexResponseToOpenAI, codexchat.ConvertCodexResponseToOpenAINonStream},
		{translator.FormatClaude, codexclaude.ConvertClaudeRequestToCodex, codexclaude.ConvertCodexResponseToClaude, codexclaude.ConvertCodexResponseToClaudeNonStream},
		{translator.FormatGemini, codexgemini.ConvertGeminiRequestToCodex, codexgemini.ConvertCodexResponseToGemini, codexgemini.ConvertCodexResponseToGeminiNonStream},
	} {
		r.Register(pair.source, translator.FormatOpenAIResponse, pair.request, translator.ResponseTransform{Stream: pair.stream, NonStream: func(ctx context.Context, model string, original, request, response []byte, state *any) []byte {
			return pair.flat(ctx, model, original, request, copilotWrapResponsesTerminalEvent(response), state)
		}})
	}
	return r
}()

// Request and response formats may be chosen independently. Registry keys
// are always (client format, upstream format), even for the return path.
func CopilotTranslationRegistry(client, upstream translator.Format) *translator.Registry {
	if upstream == translator.FormatOpenAIResponse && copilotResponses.HasRequestTransformer(client, upstream) {
		return copilotResponses
	}
	return translator.Default()
}

// Convert the envelope once when the original and working requests match.
func TranslateCopilotRequestPair(r *translator.Registry, from, to translator.Format, model string, original, working []byte, stream bool) ([]byte, []byte, error) {
	convert := func(body []byte) ([]byte, error) {
		if from == to {
			return body, nil
		}
		if to == translator.FormatOpenAIResponse && from == translator.FormatGemini {
			return convertCopilotGeminiRequestToResponses(model, body, stream)
		}
		if from == translator.FormatGemini {
			var err error
			body, err = normalizeCopilotGeminiCallIDs(body)
			if err != nil {
				return nil, err
			}
		}
		media := map[string]any(nil)
		if to == translator.FormatOpenAI && (from == translator.FormatClaude || from == translator.FormatOpenAIResponse) {
			body, media = copilotDetachToolMedia(body, from)
		}
		wire, err := r.TranslateRequestChecked(from, to, model, body, stream)
		if err != nil {
			return nil, err
		}
		if to != translator.FormatOpenAIResponse {
			if to == translator.FormatOpenAI {
				wire = copilotRestoreToolMedia(wire, media)
			}
			return wire, nil
		}
		// Discard Codex-only wire defaults before applying account policy.
		doc := jsondoc.NewDoc(wire)
		src := gjson.ParseBytes(body)
		for _, field := range []string{"store", "include", "parallel_tool_calls", "service_tier", "top_p", "temperature", "tool_choice"} {
			if v := src.Get(field); v.Exists() {
				if field != "tool_choice" || v.Type == gjson.String {
					_ = doc.SetRaw(field, v.Raw)
				}
			} else {
				_ = doc.Delete(field)
			}
		}
		if !src.Get("reasoning_effort").Exists() && !src.Get("thinking").Exists() && !src.Get("output_config.effort").Exists() {
			_ = doc.Delete("reasoning")
		}
		for _, key := range []string{"max_completion_tokens", "max_tokens"} {
			if limit := src.Get(key); limit.Exists() {
				_ = doc.SetRaw("max_output_tokens", limit.Raw)
				break
			}
		}
		_ = doc.Set("stream", stream)
		return doc.Bytes(), nil
	}
	body, err := convert(working)
	if err != nil || bytes.Equal(original, working) {
		return body, body, err
	}
	orig, err := convert(original)
	return orig, body, err
}
