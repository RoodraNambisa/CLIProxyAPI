package translator

import (
	"fmt"
	"sync"
	"testing"
)

func TestTranslationOptionsAreLocalToEachCall(t *testing.T) {
	r := NewRegistry()
	r.RegisterWithOptions("source", "target", func(model string, _ []byte, _ bool, opts RequestOptions) []byte {
		info := opts.Model(model, "example")
		if info == nil || info.ID != model {
			t.Error("missing bound model")
			return nil
		}
		return []byte(fmt.Sprintf("%d/%t", info.MaxCompletionTokens, opts.PreserveThinking))
	}, ResponseTransform{})
	r.Register("source", "target", nil, ResponseTransform{})
	var wg sync.WaitGroup
	for limit := 1; limit <= 12; limit++ {
		wg.Go(func() {
			opts := RequestOptions{ModelInfo: &ModelInfo{ID: "same", MaxCompletionTokens: limit}, PreserveThinking: limit%2 == 0}
			want := fmt.Sprintf("%d/%t", limit, opts.PreserveThinking)
			for range 32 {
				if got := string(r.TranslateRequestWithOptions("source", "target", "same", nil, false, opts)); got != want {
					t.Errorf("got %q, want %q", got, want)
					return
				}
			}
		})
	}
	wg.Wait()
	r.Register("source", "target", func(_ string, _ []byte, _ bool) []byte { return []byte("legacy") }, ResponseTransform{})
	if got := string(r.TranslateRequestWithOptions("source", "target", "same", nil, false, RequestOptions{PreserveThinking: true})); got != "legacy" {
		t.Fatal("a replacement transform did not supersede the previous one")
	}
}
