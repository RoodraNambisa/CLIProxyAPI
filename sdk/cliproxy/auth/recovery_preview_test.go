package auth

import (
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

// A lookup is outside manager locks. Advance one published input while
// the previous preview is still reading its model membership.
type changingRecoveryDirectory struct {
	modelQueries
	change func()
}

func (r *changingRecoveryDirectory) ClientSupportsModel(id, model string) bool {
	supported := r.modelQueries.ClientSupportsModel(id, model)
	if change := r.change; change != nil {
		r.change = nil
		change()
	}
	return supported
}

func TestWebsocketRecoveryDiscardsSupersededPreview(t *testing.T) {
	for _, change := range []string{"alias", "provider", "credential"} {
		t.Run(change, func(t *testing.T) {
			const model = "recovery-example"
			m := NewManager(nil, &RoundRobinSelector{}, nil)
			m.RegisterExecutor(&routingPreviewExecutor{})
			a := registerPreviewAuth(t, m, previewCredential("recovery-test", 1), model)
			r := &changingRecoveryDirectory{modelQueries: m.models}
			m.models = r
			r.change = func() {
				switch change {
				case "alias":
					m.SetOAuthModelAlias(map[string][]config.OAuthModelAlias{"codex": {{Name: "changed", Alias: model}}})
				case "provider":
					m.UnregisterExecutor("codex")
				case "credential":
					if err := m.Delete(WithSkipPersist(t.Context()), a.ID); err != nil {
						t.Fatal(err)
					}
				}
			}
			ok, reset := m.websocketRecoveryPool(t.Context(), []string{"codex"}, model, core.Options{}, "gone")
			if r.change != nil {
				t.Fatal("preview never checked the candidate")
			}
			if ok || reset != (time.Time{}) {
				t.Errorf("stale %s reported ready=%v reset=%v", change, ok, reset)
			}
		})
	}
}

func TestWebsocketRouteReadyRejectsWithdrawnOwner(t *testing.T) {
	m := NewManager(nil, &RoundRobinSelector{}, nil)
	m.RegisterExecutor(&routingPreviewExecutor{})
	const model = "pinned-route"
	selected := registerPreviewAuth(t, m, previewCredential("pinned-preview", 3), model)
	if !m.WebsocketRouteReady(selected, model) {
		t.Fatal("original was unavailable")
	}
	registerPreviewAuth(t, m, previewCredential("pinned-preview", 3), model)
	if m.WebsocketRouteReady(selected, model) {
		t.Fatal("old owner inherited a new registration")
	}
}

func TestLegacySelectionUsesOneAliasVersionForAvailabilityAndCooldown(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		model := "legacy-route"
		m := NewManager(nil, &RoundRobinSelector{}, nil)
		m.RegisterExecutor(&routingPreviewExecutor{})
		apply := func(value string) {
			m.SetOAuthModelAlias(map[string][]config.OAuthModelAlias{"codex": {{Name: value, Alias: model}}})
		}
		apply("previous-model")
		a := previewCredential("legacy-alias", 2)
		until := time.Now().Add(time.Hour)
		a.ModelStates = map[string]*ModelState{"previous-model": {Unavailable: true, Status: StatusError, NextRetryAfter: until, Quota: QuotaState{Exceeded: true, NextRecoverAt: until}}}
		registerPreviewAuth(t, m, a, model)
		r := &changingRecoveryDirectory{modelQueries: m.models, change: func() { apply("next-model") }}
		m.models = r
		pick := func() (*Auth, error) {
			if mixed {
				picked, _, _, err := m.pickNextMixedLegacy(t.Context(), []string{"codex"}, model, core.Options{}, nil, nil)
				return picked, err
			}
			picked, _, err := m.pickNextLegacy(t.Context(), "codex", model, core.Options{}, nil)
			return picked, err
		}
		selected, err := pick()
		if r.change != nil {
			t.Fatal("test did not reach alias check")
		}
		if err == nil || selected != nil {
			t.Errorf("mixed=%v: selector ignored the original alias cooldown", mixed)
		}
		if selected, err := pick(); err != nil || selected == nil {
			t.Errorf("mixed=%v: next attempt missed new alias: %v", mixed, err)
		}
	}
}
