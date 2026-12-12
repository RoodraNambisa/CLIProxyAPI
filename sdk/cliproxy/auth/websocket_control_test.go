package auth

import (
	"errors"
	"net/http"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestPrepareWebsocketSteerRejectsChangedBinding(t *testing.T) {
	for _, change := range []string{"rotate", "priority", "reload", "projection"} {
		t.Run(change, func(t *testing.T) {
			m := NewManager(nil, nil, nil)
			cfg := &config.Config{Codex: config.CodexConfig{ResponseSteering: true}}
			credential := managedLifecycleAuth()
			credential.Attributes["websockets"] = "true"
			credential.Attributes["config_kind"] = "codex"
			cfg.CodexKey = []config.CodexKey{{APIManagement: config.APIManagement{CredentialID: "channel"}, APIKey: "old", Websockets: true}}
			cfg.IndexAPICredentials()
			m.SetConfig(cfg)
			ctx := m.WithRoutingPolicySnapshot(WithSkipPersist(t.Context()))
			bound, err := m.Register(ctx, credential)
			if err != nil {
				t.Fatal(err)
			}
			// Keep the old instance in flight even when its API key rotates.
			_, release, active := bound.BeginRuntimeExecution(ctx)
			if !active {
				t.Fatal("missing active lease")
			}
			defer release()
			switch change {
			case "rotate":
				next := bound.Clone()
				next.Attributes["api_key"] = "new"
				if _, err = m.Update(ctx, next); err != nil {
					t.Fatal(err)
				}
			case "projection":
				// The new configuration may arrive before its credential update.
				next, errClone := config.Clone(cfg)
				if errClone != nil {
					t.Fatal(errClone)
				}
				mode := config.DisableImageGenerationAll
				next.CodexKey[0].DisableImageGeneration = &mode
				m.SetConfig(next)
			}
			calls := 0
			frame, err := PrepareWebsocketSteer(ctx, bound, cfg, func(policy CodexImageToolPolicy) ([]byte, error) {
				calls++
				switch change {
				case "priority":
					next := bound.Clone()
					next.Attributes["priority"] = "5"
					if _, errUpdate := m.Update(ctx, next); errUpdate != nil {
						t.Fatal(errUpdate)
					}
				case "reload":
					next, errClone := config.Clone(cfg)
					if errClone != nil {
						t.Fatal(errClone)
					}
					next.AuthModelExclusions = []config.AuthModelExclusionRule{{Providers: []string{"codex"}, DisableImageGeneration: true}}
					m.SetConfig(next)
				}
				return []byte("stale"), nil
			})
			if err == nil || frame != nil {
				t.Fatal("stale frame was allowed")
			}
			if change == "rotate" || change == "projection" {
				if calls != 0 {
					t.Fatal("prepared using another credential revision")
				}
			} else {
				var rejected *Error
				if !errors.As(err, &rejected) || rejected.HTTPStatus != http.StatusConflict || calls != 1 {
					t.Fatalf("expected a local conflict, got %v", err)
				}
			}
		})
	}
}
