package claude

import (
	"context"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
)

func TestStreamPinsOriginalPolicy(t *testing.T) {
	first, second := cache.NewConversations(), cache.NewConversations()
	defer first.Close()
	defer second.Close()
	start := WithSignaturePolicy(cache.WithConversations(context.Background(), first), "caller", true, false)
	changed := WithSignaturePolicy(cache.WithConversations(context.Background(), second), "other", false, true)
	const model = "claude-sonnet-4-5-thinking"
	request := []byte(`{"model":"` + model + `"}`)
	text := []byte(`{"response":{"candidates":[{"content":{"parts":[{"text":"fixture","thought":true}]}}]}}`)
	value := strings.Repeat("a", 64)
	last := []byte(`{"response":{"candidates":[{"content":{"parts":[{"text":"","thought":true,"thoughtSignature":"` + value + `"}]}}]}}`)
	var param any
	ConvertAntigravityResponseToClaude(start, model, request, request, text, &param)
	ConvertAntigravityResponseToClaude(changed, model, request, request, last, &param)
	if first.GetCachedSignature("caller", model, "fixture") != value {
		t.Fatal("stream did not retain initial owner")
	}
	if first.GetCachedSignature("other", model, "fixture") != "" || second.GetCachedSignature("caller", model, "fixture") != "" || cache.GetCachedSignature(model, "fixture") != "" {
		t.Fatal("stream state crossed callers")
	}
	param = nil
	ConvertAntigravityResponseToClaude(changed, model, request, request, text, &param)
	ConvertAntigravityResponseToClaude(start, model, request, request, last, &param)
	if second.GetCachedSignature("other", model, "fixture") != "" {
		t.Fatal("disabled window retained state")
	}
}
