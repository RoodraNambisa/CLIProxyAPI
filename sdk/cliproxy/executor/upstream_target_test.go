package executor

import (
	"encoding/json"
	"net/url"
	"strings"
	"testing"
)

func TestUpstreamTargetPublicTemplates(t *testing.T) {
	for raw, want := range map[string]string{
		"https://example.invalid:00000443/v1/messages": "https://example.invalid:443/v1/messages",
		"https://" + url.UserPassword("fixture", "secret").String() + "@EXAMPLE.invalid:443/private/tenant/v1/responses?token=secret#secret": "https://example.invalid:443/v1/responses",
		"wss://api.openai.com/v1/live/sessions/session_secret/attach":                                                                        "wss://api.openai.com/v1/live/sessions/{id}/attach",
		"https://example.invalid/v1/projects/secret/locations/us/models/private:generateContent?key=hidden":                                  "https://example.invalid/models/{model}:generateContent",
		"http://[::1]:8181/secret": "http://[::1]:8181", "https://example.invalid/prefix/secret%3Ftoken": "https://example.invalid",
		"https://sk-secret.example.invalid/admin": "", "file:///etc/secret": "", "https://secret%0a.invalid/": "", "//secret": "",
	} {
		got := UpstreamTarget(raw)
		if got != want || UpstreamTarget(got) != got {
			t.Errorf("%s got %q want %q", raw, got, want)
		}
	}
}

func TestUpstreamTargetRetryMetadata(t *testing.T) {
	d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
	first := bindHistoryAttempt(t.Context(), d, slot, "a")
	u, _ := url.Parse("https://first.example.invalid/gateway/private/v1/responses?key=secret")
	SetUpstreamTarget(first, u)
	if got := DispatchedTarget(first); got != "" {
		t.Fatal("reported before dispatch")
	}
	MarkUpstreamAttempt(first)
	FinishUpstreamUsage(first, attemptIndexA, true, 503, 0, "")
	other := bindHistoryAttempt(t.Context(), d, slot, "b")
	SetWebsocketTarget(other, "wss://second.example.invalid/v1/responses?request=secret")
	MarkUpstreamAttempt(other)
	h := FinishUpstreamUsage(other, attemptIndexB, false, 200, 0, "")
	if h.Len() != 2 || !h.MatchesTarget(func(s string) bool { return strings.Contains(s, "first.example") }) || h.At(1).UpstreamTarget != DispatchedTarget(other) || h.At(0).UpstreamTarget != DispatchedTarget(first) {
		t.Fatalf("wrong per-attempt target %+v", h)
	}
	raw, err := json.Marshal(h)
	if err != nil || strings.Contains(string(raw), "secret") || strings.Contains(string(raw), "private") {
		t.Error("sensitive output")
	}
	var imported AttemptHistory
	if json.Unmarshal(raw, &imported) != nil || imported.At(1).UpstreamTarget != h.At(1).UpstreamTarget {
		t.Fatal("lost retry target")
	}
	if !json.Valid(raw) {
		t.Fatal("bad JSON")
	}
}
