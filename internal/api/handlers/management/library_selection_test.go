package management

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func libraryChoice(t *testing.T, h *Handler) string {
	t.Helper()
	c, w := newChatGPTWebAccountInfoRequest(http.MethodGet, "")
	h.GetChatGPTWebLibraryCleanup(c)
	var choice struct {
		Supports bool   `json:"supports_credential_revisions"`
		Revision string `json:"selection_revision"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &choice) != nil || !choice.Supports || choice.Revision == "" {
		t.Fatalf("missing selection capability: %d", w.Code)
	}
	return choice.Revision
}

func submitLibraryChoice(t *testing.T, h *Handler, body map[string]any, want int) {
	t.Helper()
	body["confirm_delete_all_files"] = true
	body["concurrency"] = 1
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	c, w := newChatGPTWebAccountInfoRequest(http.MethodPost, string(encoded))
	h.StartChatGPTWebLibraryCleanup(c)
	if w.Code != want {
		t.Fatalf("status %d, expected %d", w.Code, want)
	}
	if want == http.StatusConflict && !strings.Contains(w.Body.String(), "credential_changed") {
		t.Fatal("missing credential conflict category")
	}
}

func TestLibrarySelectionPinsListedCredentialBeforeSubmission(t *testing.T) {
	var calls atomic.Int32
	m, a := cleanupOwnerFixture(t, func(context.Context) error { calls.Add(1); return nil })
	h := &Handler{authManager: m}
	defer func() { _ = h.Shutdown(t.Context()) }()
	original := a.ManagementEditRevision()
	if original == "" {
		t.Fatal("fixture did not produce an edit revision")
	}
	if err := m.Delete(t.Context(), a.ID); err != nil {
		t.Fatal(err)
	}
	next, err := m.Register(t.Context(), &coreauth.Auth{ID: a.ID, FileName: a.FileName, Provider: a.Provider, Status: coreauth.StatusActive})
	if err != nil || next.ManagementEditRevision() == original {
		t.Fatal("fixture did not replace account")
	}
	submitLibraryChoice(t, h, map[string]any{"names": []string{a.FileName}, "credential_revisions": map[string]string{a.FileName: original}}, http.StatusConflict)
	if calls.Load() != 0 || m.LibraryCleanup().Done() != nil {
		t.Fatal("an obsolete selection reached cleanup")
	}
	submitLibraryChoice(t, h, map[string]any{"names": []string{next.FileName}, "credential_revisions": map[string]string{next.FileName: next.ManagementEditRevision()}}, http.StatusAccepted)
	<-m.LibraryCleanup().Done()
	if calls.Load() != 1 {
		t.Fatal("fresh selection was not processed exactly once")
	}
}

func TestLibraryAllSelectionRejectsStaleMembershipOrScope(t *testing.T) {
	m, a := cleanupOwnerFixture(t, func(context.Context) error { return nil })
	h := &Handler{authManager: m}
	defer func() { _ = h.Shutdown(t.Context()) }()
	first := libraryChoice(t, h)
	if _, err := m.Register(t.Context(), &coreauth.Auth{ID: "other-provider", Provider: "other"}); err != nil {
		t.Fatal(err)
	}
	if first != libraryChoice(t, h) {
		t.Fatal("unrelated provider invalidated a selection")
	}
	if _, err := m.Register(t.Context(), &coreauth.Auth{ID: "added.json", FileName: "added.json", Provider: a.Provider, Status: coreauth.StatusActive}); err != nil {
		t.Fatal(err)
	}
	submitLibraryChoice(t, h, map[string]any{"all": true, "selection_revision": first}, http.StatusConflict)
	second := libraryChoice(t, h)
	m.SetStore(nil)
	submitLibraryChoice(t, h, map[string]any{"all": true, "selection_revision": second}, http.StatusConflict)
	if m.LibraryCleanup().Done() != nil {
		t.Fatal("stale selection submitted")
	}
	submitLibraryChoice(t, h, map[string]any{"all": true, "selection_revision": libraryChoice(t, h)}, http.StatusAccepted)
	<-m.LibraryCleanup().Done()
	if total := m.LibraryCleanup().Snapshot().TotalCredentials; total != 2 {
		t.Fatal(total)
	}
}

func TestLibrarySelectionRejectsInvalidConditions(t *testing.T) {
	m, a := cleanupOwnerFixture(t, func(context.Context) error { return nil })
	h := &Handler{authManager: m}
	defer func() { _ = h.Shutdown(t.Context()) }()
	names := []string{a.FileName}
	revisions := map[string]string{a.FileName: a.ManagementEditRevision()}
	for _, body := range []map[string]any{
		{"names": names, "credential_revisions": nil},
		{"names": names, "credential_revisions": map[string]string{}},
		{"names": names, "credential_revisions": map[string]string{a.FileName: " "}},
		{"names": names, "credential_revisions": map[string]string{a.FileName: "ok", "extra": "wrong"}},
		{"names": []string{a.FileName, a.FileName}, "credential_revisions": map[string]string{a.FileName: a.ManagementEditRevision(), "extra": "wrong"}},
		{"names": names, "selection_revision": "wrong-scope"},
		{"all": true, "credential_revisions": revisions},
		{"all": true, "selection_revision": nil},
		{"all": true, "selection_revision": " "},
	} {
		submitLibraryChoice(t, h, body, http.StatusBadRequest)
	}
	if m.LibraryCleanup().Done() != nil {
		t.Fatal("invalid condition started a job")
	}
}

func TestLibrarySelectionRevisionSurvivesOnlyOneBinding(t *testing.T) {
	first, _ := cleanupOwnerFixture(t, func(context.Context) error { return nil })
	next, _ := cleanupOwnerFixture(t, func(context.Context) error { return nil })
	h := &Handler{authManager: first}
	defer func() { _ = h.Shutdown(t.Context()) }()
	selection := libraryChoice(t, h)
	h.SetAuthManager(next)
	h.SetAuthManager(first)
	submitLibraryChoice(t, h, map[string]any{"all": true, "selection_revision": selection}, http.StatusConflict)
	if first.LibraryCleanup().Done() != nil || next.LibraryCleanup().Done() != nil {
		t.Fatal("conflicting request created a task")
	}
}
