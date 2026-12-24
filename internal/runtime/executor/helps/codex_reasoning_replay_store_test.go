package helps

import (
	"testing"
)

func BenchmarkCodexReplayLookupMiss(b *testing.B) {
	ctx := b.Context()
	body := []byte(`{"prompt_cache_key":"fresh-session","input":[{"role":"user","content":"sample"}]}`)
	b.ReportAllocs()
	for b.Loop() {
		out, scope := ApplyCodexReasoningReplay(ctx, "claude", "sample-owner", "sample-model", nil, body, nil, nil, nil)
		if !scope.valid() || len(out) != len(body) {
			b.Fatal("unexpected missing session")
		}
	}
}

// The legacy entry point and zero-value scopes share only the standalone store.
var codexReasoningReplayStore = &standaloneClients.replay

func getCodexReasoningReplayItems(scope CodexReasoningReplayScope) ([][]byte, bool) {
	entry, ok := scope.history().lookup(codexReasoningReplayKey(scope))
	if !ok {
		return nil, false
	}
	return cloneCodexReplayItems(entry.items), true
}
func getCodexReasoningReplayTurns(scope CodexReasoningReplayScope) []codexReasoningReplayTurn {
	entry, ok := scope.history().lookup(codexReasoningReplayKey(scope))
	if !ok {
		return nil
	}
	return entry.cloneTurns()
}

func TestClientReplayRejectsLatePublicationAndReleasesContents(t *testing.T) {
	var owner ClientSessions
	_, scope := owner.ApplyCodexReasoningReplay(t.Context(), "claude", "account", "model", nil, []byte(`{"prompt_cache_key":"fixture","input":[]}`), nil, nil, nil)
	items := [][]byte{[]byte("example")}
	if !setCodexReasoningReplayItems(scope, items) {
		t.Fatal("no replay stored")
	}
	owner.Close()
	owner.Close()
	if _, ok := getCodexReasoningReplayItems(scope); ok || owner.replay.totalBytes != 0 || len(owner.replay.entries) != 0 {
		t.Fatal("history retained after close")
	}
	if setCodexReasoningReplayItems(scope, items) || appendCodexReasoningReplayTurn(scope, codexReasoningReplayTurn{items: items}) {
		t.Fatal("closed history accepted a delayed response")
	}
}
