package management

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestOAuthCommitAdmissionAndResult(t *testing.T) {
	for _, provider := range []string{"anthropic", "antigravity", "xai", "kimi", "copilot", "meta", "devin", "google-ultra"} {
		t.Run(provider, func(t *testing.T) {
			s := newOAuthSessionStore(time.Minute)
			s.Register("cancel", provider)
			s.Cancel("cancel")
			s.Register("start", provider)
			reject := func(context.Context) error { t.Fatal("unexpected write"); return nil }
			s.commitLogin(t.Context(), "cancel", provider, reject)
			s.commitLogin(t.Context(), "start", "other", reject)

			type key struct{}
			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), key{}, "origin"))
			defer cancel()
			writes := 0
			s.commitLogin(ctx, "start", provider, func(commit context.Context) error {
				writes++
				cancel()
				if commit.Err() != nil || commit.Value(key{}) != "origin" || s.Cancel("start") {
					t.Error("commit lost its original target or was cancelled")
				}
				s.commitLogin(t.Context(), "start", provider, reject)
				return nil
			})
			s.commitLogin(t.Context(), "start", provider, reject)
			if outcome, ok := s.lookupSession("start", true); !ok || outcome.Status != "" || outcome.Phase != oauthSessionPhaseComplete || writes != 1 {
				t.Error("missing unique commit receipt")
			}
			s.Register("failed", provider)
			s.commitLogin(t.Context(), "failed", provider, func(context.Context) error {
				return errors.New("synthetic-private-path")
			})
			if outcome, ok := s.lookupSession("failed", true); !ok || outcome.Status == "" || strings.Contains(outcome.Status, "private") {
				t.Error("failure must be terminal and exclude storage details")
			}
		})
	}
}
