package executor

import (
	"testing"
	"time"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestAntigravityAccountStateMatchesRuntimeOwner(t *testing.T) {
	a, b := coreauth.NewManager(nil, nil, nil), coreauth.NewManager(nil, nil, nil)
	t.Cleanup(func() { _ = a.CloseExecutors(); _ = b.CloseExecutors() })
	register := func(m *coreauth.Manager) *coreauth.Auth {
		t.Helper()
		entry, err := m.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{ID: t.Name(), Provider: "antigravity", Metadata: map[string]any{"type": "antigravity"}})
		if err != nil {
			t.Fatal(err)
		}
		return entry
	}
	first, peer := register(a), register(b)
	now := time.Now()
	wait := time.Minute
	markAntigravityShortCooldown(first, "model", now, wait)
	markAntigravityPreferCredits(first, "model", now, &wait)
	if active, _ := antigravityIsInShortCooldown(first.Clone(), "model", now); !active {
		t.Error("clone lost short cooldown")
	}
	if active, _ := antigravityIsInShortCooldown(peer, "model", now); active {
		t.Error("cooldown crossed services")
	}
	if antigravityShouldPreferCredits(peer, "model", now) {
		t.Error("payment preference crossed services")
	}
	markAntigravityCreditsPermanentlyDisabled(first)
	recordAntigravityCreditsFailure(peer, now)
	if !antigravityCreditsDisabled(first, now) || !antigravityCreditsDisabled(peer, now) {
		t.Error("one account suppressed a different account's failure record")
	}
	if !antigravityCreditsDisabled(first, now.Add(time.Hour*6)) || antigravityCreditsDisabled(peer, now.Add(time.Hour*6)) {
		t.Error("temporary and permanent failures confused")
	}
}

func TestAntigravityAccountRetirementDiscardsDelayedRefresh(t *testing.T) {
	m := coreauth.NewManager(nil, nil, nil)
	t.Cleanup(func() { _ = m.CloseExecutors() })
	ctx := coreauth.WithSkipPersist(t.Context())
	first, err := m.Register(ctx, &coreauth.Auth{Provider: "antigravity", ID: t.Name()})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	key := coreauth.AntigravityCreditsCredentialKey(first)
	state := first.AntigravityCreditsState()
	pending, refresh := state.BeginRefresh(ctx, key, now)
	if refresh == nil {
		t.Fatal("no refresh")
	}
	next, err := m.Update(coreauth.WithForceRuntimeReplacement(ctx), first.Clone())
	if err != nil {
		t.Fatal(err)
	}
	if pending.Err() == nil || !first.RuntimeInstanceRetired() {
		t.Fatal("retired account kept a pending refresh")
	}
	markAntigravityCreditsPermanentlyDisabled(next)
	markAntigravityCreditsAvailable(first, now)
	if next.AntigravityCreditsState() == state || !antigravityCreditsDisabled(next, now) {
		t.Fatal("replacement inherited the old state")
	}
	if hint, ok := next.AntigravityCreditsHint(); !ok || !hint.PermanentlyUnavailable || !hint.MatchesAuth(next) {
		t.Fatal("new owner missing its hint")
	}
}
