package helps

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageModalitySubsets(t *testing.T) {
	var b StreamUsageBuffer
	b.ObserveOpenAIStream([]byte(`data: {"usage":{"prompt_tokens_details":{"text_tokens":4,"audio_tokens":2,"cached_audio_tokens":1},"input_tokens_details":{"image_tokens":3,"cached_tokens_details":{"text_tokens":2,"image_tokens":0}}}}`))
	b.ObserveOpenAIStream([]byte(`data: {"usage":{"input_tokens":9,"output_tokens":7,"total_tokens":16,"completion_tokens_details":{"text_tokens":2,"audio_tokens":5,"image_tokens":-1},"output_tokens_details":{"audio_tokens":0,"image_tokens":"3"}}}`))
	d, ok := b.Detail()
	if !ok || d.TotalTokens != 16 || *d.TextInputTokens != 4 || *d.AudioInputTokens != 2 || *d.ImageInputTokens != 3 || *d.CachedTextTokens != 2 || *d.CachedAudioTokens != 1 || *d.CachedImageTokens != 0 || *d.TextOutputTokens != 2 || *d.AudioOutputTokens != 0 || d.ImageOutputTokens != nil {
		t.Fatalf("openai counters %+v", d)
	}
	image, ok := ParseCodexImageToolUsage([]byte(`{"response":{"tool_usage":{"image_gen":{"model":"im","output_tokens":4,"output_tokens_details":{"image_tokens":4}}}}}`))
	if !ok || image.ResponseModel != "im" || image.ImageOutputTokens == nil || *image.ImageOutputTokens != 4 {
		t.Fatal("lost image tool breakdown")
	}
	g := ParseGeminiUsage([]byte(`{"usageMetadata":{"totalTokenCount":25,"promptTokensDetails":[{"modality":"IMAGE","tokenCount":4}],"toolUsePromptTokensDetails":[{"modality":"IMAGE","tokenCount":2}],"cacheTokensDetails":[{"modality":"audio","token_count":3}],"candidatesTokensDetails":[{"modality":"TEXT","tokenCount":0},{"modality":"AUDIO","tokenCount":7}]}}`))
	g = mergeObservedUsageDetail(g, usage.Detail{OutputTokens: 9}, true)
	if g.TotalTokens != 25 || *g.ImageInputTokens != 6 || *g.CachedAudioTokens != 3 || *g.AudioOutputTokens != 7 || *g.TextOutputTokens != 0 || g.TextInputTokens != nil {
		t.Fatalf("gemini counters %+v", g)
	}
}
