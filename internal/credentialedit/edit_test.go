package credentialedit

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestChildMutationBindsParentRevisionAndRebuildsLookups(t *testing.T) {
	cfg := &config.Config{OpenAICompatibility: []config.OpenAICompatibility{{Name: "test", BaseURL: "https://example.invalid", APIManagement: config.APIManagement{CredentialID: "parent"}}}}
	parent, _ := Find(cfg, "parent")
	first := Mutation{Kind: "openai", ParentID: "parent", Revision: parent.Revision(), Values: map[string]json.RawMessage{"api-key": json.RawMessage(`"fixture"`)}}
	id, err := Apply(cfg, Create, "", first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = Apply(cfg, Create, "", first); !errors.Is(err, ErrParentChanged) {
		t.Fatalf("stale create: %v", err)
	}
	child, ok := cfg.APICredentialByID(id)
	if !ok || child.Parent == nil || child.Parent.CredentialID != "parent" {
		t.Fatal("missing child")
	}
	oldVersion := child.Revision()
	if _, err = Apply(cfg, Patch, "parent", Mutation{Revision: parent.Revision(), Values: map[string]json.RawMessage{"priority": json.RawMessage("1")}}); err != nil {
		t.Fatal(err)
	}
	if _, err = Apply(cfg, Delete, id, Mutation{Revision: oldVersion}); !errors.Is(err, ErrChanged) {
		t.Fatalf("old child revision survived parent edit: %v", err)
	}
	fresh, _ := cfg.APICredentialByID(id)
	if _, err = Apply(cfg, Delete, id, Mutation{Revision: fresh.Revision()}); err != nil {
		t.Fatal(err)
	}
	if _, ok = cfg.APICredentialByID(id); ok || !cfg.OpenAICompatibility[0].Disabled {
		t.Fatal("deleted key is still reachable")
	}
}

func TestProviderDraftKeepsUnrelatedChannelsAndRejectsUnknownFields(t *testing.T) {
	cfg := &config.Config{CodexKey: []config.CodexKey{
		{APIManagement: config.APIManagement{CredentialID: "left"}, APIKey: "a", BaseURL: "https://example.invalid"},
		{APIManagement: config.APIManagement{CredentialID: "right"}, APIKey: "b", BaseURL: "https://example.invalid"},
	}}
	cfg.IndexAPICredentials()
	left, _ := Find(cfg, "left")
	right, _ := Find(cfg, "right")
	before := right.Revision()
	if _, err := Apply(cfg, Patch, "left", Mutation{Revision: left.Revision(), Values: map[string]json.RawMessage{"priority": json.RawMessage("2")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := Apply(cfg, Patch, "right", Mutation{Revision: before, Values: map[string]json.RawMessage{"disabled": json.RawMessage("true")}}); err != nil {
		t.Fatal(err)
	}
	if cfg.CodexKey[0].Priority != 2 || !cfg.CodexKey[1].Disabled {
		t.Fatal("unrelated changes lost")
	}
	right, _ = Find(cfg, "right")
	revision := right.Revision()
	if _, err := Apply(cfg, Patch, "right", Mutation{Revision: revision, Values: map[string]json.RawMessage{"priority": json.RawMessage("9"), "credential-id": json.RawMessage(`"other"`)}}); err == nil || right.Revision() != revision {
		t.Fatal("server-owned fields accepted or partial mutation leaked")
	}
}
