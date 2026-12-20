package auth

import (
	"testing"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

func TestImageCooldownSurvivesSkippedStaleQuotaUpdate(t *testing.T) {
	manager := NewManager(nil, &FillFirstSelector{}, nil)
	const reason = "chatgpt_web_image_quota"
	const model = chatgptwebauth.ImageModel
	before, err := manager.Register(t.Context(), &Auth{
		ID: t.Name(), Provider: chatgptwebauth.Provider, Status: StatusActive,
		Metadata:    map[string]any{"quota_state": "exhausted", "image_quota_remaining": 0, "quota_updated_at": "2000-01-01T00:00:00Z"},
		ModelStates: map[string]*ModelState{model: {Status: StatusError, Unavailable: true, NextRetryAfter: time.Now().Add(time.Hour), Quota: QuotaState{Exceeded: true, Reason: reason}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// The installation and model state are unchanged. Only the observation
	// that the account refresh is about to replace has become obsolete.
	_, matched, err := manager.MutateRuntimeMetadataIfCurrent(t.Context(), before, func(a *Auth) {
		a.Metadata["quota_updated_at"] = "2000-01-01T00:00:01Z"
	})
	if err != nil || !matched {
		t.Fatalf("newer observation: %t, %v", matched, err)
	}
	current, matched, err := manager.MutateRuntimeMetadataAndClearModelCooldownIfCurrent(t.Context(), before, model, reason, func(a *Auth) {
		if a.Metadata["quota_updated_at"] == before.Metadata["quota_updated_at"] {
			a.Metadata["image_quota_remaining"] = 3
			a.Metadata["quota_state"] = "available"
		}
		a.Metadata["plan_type"] = "changed"
	})
	if err != nil || !matched || current == nil {
		t.Fatalf("update: %t, %v", matched, err)
	}
	if current.Metadata["plan_type"] != "changed" {
		t.Fatal("independent profile edit was lost")
	}
	state := current.ModelStates[model]
	if state == nil || !state.Unavailable || !state.Quota.Exceeded || state.Quota.Reason != reason {
		t.Fatal("skipped quota update resumed an exhausted model")
	}
}
