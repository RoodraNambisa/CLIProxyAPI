package signature

import (
	"strings"

	"github.com/tidwall/gjson"
)

func IsDevinOpenAIReasoningSignature(raw string) bool {
	if len(raw) > MaxGPTReasoningSignatureLen {
		return false
	}
	s := strings.TrimSpace(raw)
	if !strings.HasPrefix(s, "[") || !strings.HasSuffix(s, "]") || !gjson.Valid(s) {
		return false
	}
	valid := false
	gjson.Parse(s).ForEach(func(_, item gjson.Result) bool {
		token := item.Get("encrypted_content")
		valid = item.IsObject() && item.Get("type").String() == "reasoning" && token.Type == gjson.String && IsValidGPTReasoningSignature(token.String())
		return valid
	})
	return valid
}
