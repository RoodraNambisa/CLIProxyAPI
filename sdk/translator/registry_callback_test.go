package translator

import (
	"context"
	"testing"
)

// TryLock makes the regression deterministic without leaking a goroutine on failure.
func TestTransformsRunOutsideRegistryLock(t *testing.T) {
	r := NewRegistry()
	const source, target Format = "from", "to"
	calls := 0
	register := func() {
		calls++
		if !r.mu.TryLock() {
			t.Error("transform ran under the registry lock")
			return
		}
		r.mu.Unlock()
		r.Register("other", "custom", func(_ string, raw []byte, _ bool) []byte { return raw }, ResponseTransform{})
	}
	r.Register(source, target, func(_ string, raw []byte, _ bool) []byte { register(); return raw }, ResponseTransform{
		Stream:     func(context.Context, string, []byte, []byte, []byte, *any) [][]byte { register(); return nil },
		NonStream:  func(context.Context, string, []byte, []byte, []byte, *any) []byte { register(); return nil },
		TokenCount: func(context.Context, int64) []byte { register(); return nil },
	})
	r.TranslateRequest(source, target, "example", []byte("{}"), false)
	r.TranslateStream(t.Context(), target, source, "example", nil, nil, nil, nil)
	r.TranslateNonStream(t.Context(), target, source, "example", nil, nil, nil, nil)
	r.TranslateTokenCount(t.Context(), target, source, 0, nil)
	if calls != 4 || !r.HasRequestTransformer("other", "custom") {
		t.Error("expected four transforms and reentrant registration")
	}
}

func BenchmarkTranslationDispatch(b *testing.B) {
	r := NewRegistry()
	r.Register("a", "b", func(_ string, body []byte, _ bool) []byte { return body }, ResponseTransform{
		Stream: func(_ context.Context, _ string, _, _, raw []byte, _ *any) [][]byte { return [][]byte{raw} },
	})
	body := []byte(`{"model":"example","input":"test"}`)
	b.Run("request", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			r.TranslateRequest("a", "b", "example", body, false)
		}
	})
	b.Run("chunk", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			r.TranslateStream(b.Context(), "b", "a", "example", nil, nil, body, nil)
		}
	})
}
