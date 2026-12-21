package translator

import (
	"context"
	"testing"
)

func TestContextAndLegacyRequestTransforms(t *testing.T) {
	r := NewRegistry()
	type contextKey struct{}
	ctx := context.WithValue(context.Background(), contextKey{}, "scoped")
	r.RegisterWithContext("source", "destination", func(got context.Context, model string, raw []byte, stream bool, options RequestOptions) []byte {
		if got == nil {
			t.Fatal("nil context")
		}
		r.RegisterWithOptions("source", "destination", nil, ResponseTransform{})
		if v, _ := got.Value(contextKey{}).(string); v != "" && options.PreserveThinking {
			return []byte(v)
		}
		return []byte("fallback")
	}, ResponseTransform{})
	raw := []byte("{}")
	options := RequestOptions{PreserveThinking: true}
	if got := r.TranslateRequestContext(ctx, "source", "destination", "m", raw, true, options); string(got) != "scoped" {
		t.Fatal("context lost")
	}
	for _, got := range [][]byte{r.TranslateRequestWithOptions("source", "destination", "m", raw, true, options), r.TranslateRequestContext(nil, "source", "destination", "m", raw, true, options)} {
		if string(got) != "fallback" {
			t.Fatal("context leaked to legacy transform")
		}
	}
	r.Register("source", "destination", func(_ string, body []byte, _ bool) []byte { return body }, ResponseTransform{})
	if got := r.TranslateRequestContext(ctx, "source", "destination", "m", raw, true, options); string(got) != "{}" {
		t.Fatal("legacy callback not preserved")
	}
}
