package helps

import (
	geminicommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/common"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// NanoCandidates tracks distinct completions for streaming formats without
// the Responses image assembler. A single candidate can carry its own usage.
type NanoCandidates struct {
	count int64
	done  map[int64]struct{}
}

func NewNanoCandidates(model string, format translator.Format, body []byte) *NanoCandidates {
	if format == translator.FormatOpenAIResponse || !geminicommon.IsNanoBanana3(model) {
		return nil
	}
	n := gjson.GetBytes(body, "generationConfig.candidateCount")
	if !n.Exists() {
		n = gjson.GetBytes(body, "generation_config.candidate_count")
	}
	if n.Type != gjson.Number || n.Int() < 2 {
		return nil
	}
	return &NanoCandidates{count: n.Int(), done: make(map[int64]struct{})}
}

func (s *NanoCandidates) Terminal(payload []byte) bool {
	terminal := IsGeminiStreamTerminal(payload)
	if s == nil {
		return terminal
	}
	root := gjson.ParseBytes(payload)
	if nested := root.Get("response"); nested.IsObject() {
		root = nested
	}
	if root.Get("promptFeedback.blockReason").String() != "" {
		return terminal
	}
	var position int64
	root.Get("candidates").ForEach(func(_, item gjson.Result) bool {
		id := position
		if index := item.Get("index"); index.Exists() {
			id = index.Int()
		}
		if id >= 0 && id < s.count && item.Get("finishReason").String() != "" {
			s.done[id] = struct{}{}
		}
		position++
		return true
	})
	return terminal && int64(len(s.done)) >= s.count
}
