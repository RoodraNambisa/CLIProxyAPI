package helps

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestNanoBananaCandidateProjection(t *testing.T) {
	raw := []byte(`{"model":"gemini-nano-banana-3","generationConfig":{"candidateCount":2,"imageConfig":{"imageSize":"8K"}},"contents":[{"parts":[{"text":"large input"}]}]}`)
	slim := gjson.ParseBytes(SlimRequestBodyForTranslation(raw))
	if slim.Get("generationConfig.candidateCount").Int() != 2 || slim.Get("contents").Exists() || slim.Get("generationConfig.imageConfig").Exists() {
		t.Fatal("release must only keep image count and model")
	}
	first := []byte(`{"candidates":[{"index":0,"finishReason":"STOP"}]}`)
	next := []byte(`{"candidates":[{"index":1,"finishReason":"STOP"}]}`)
	group := NewNanoCandidates("gemini-nano-banana-3", translator.FormatOpenAI, raw)
	if group.Terminal(first) || group.Terminal(first) || !group.Terminal(next) {
		t.Fatal("candidate completion not tracked by index")
	}
	if !NewNanoCandidates("gemini-2.5-pro", translator.FormatOpenAI, raw).Terminal(first) {
		t.Fatal("unrelated stream was delayed")
	}
	group = NewNanoCandidates("gemini-nano-banana-3", translator.FormatGemini, raw)
	if !group.Terminal([]byte(`{"promptFeedback":{"blockReason":"SAFETY"}}`)) {
		t.Fatal("blocked response must not wait for images")
	}
}
