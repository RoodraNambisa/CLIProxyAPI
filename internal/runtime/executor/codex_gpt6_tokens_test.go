package executor

import "testing"

func TestCodexGPT6Tokenizer(t *testing.T) {
	for model, want := range map[string]string{"gpt-6": "o200k_base", "gpt-6-astra": "o200k_base", "GPT-6.3-ASTRA": "o200k_base", "gpt-60": "cl100k_base", "custom": "cl100k_base"} {
		enc, err := tokenizerForCodexModel(model)
		if err != nil || enc.GetName() != want {
			t.Errorf("%s: %v want %s", model, err, want)
		}
	}
}
