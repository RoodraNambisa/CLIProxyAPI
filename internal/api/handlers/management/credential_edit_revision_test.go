package management

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func editFixture(t *testing.T) (*Handler, *coreauth.Manager, func(string, string) *coreauth.Auth) {
	t.Helper()
	dir := t.TempDir()
	store := sdkAuth.NewFileTokenStore()
	store.SetBaseDir(dir)
	manager := coreauth.NewManager(store, nil, nil)
	register := func(name, owner string) *coreauth.Auth {
		t.Helper()
		a, err := manager.Register(t.Context(), &coreauth.Auth{ID: name, FileName: name, Provider: "codex", Attributes: map[string]string{"path": filepath.Join(dir, name)}, Metadata: map[string]any{"type": "codex", "email": owner + "@example.invalid"}})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	return NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: dir}, manager), manager, register
}

func TestCredentialEditsRejectSameNameReplacementAfterLookup(t *testing.T) {
	h, m, register := editFixture(t)
	old := register("editor.json", "first")
	register(old.ID, "second")
	note := "stale"
	updated, status, _ := h.credentialOperation().updateAuthFileFields(t.Context(), old, authFileFieldValues{note: &note})
	if status != http.StatusConflict || updated != nil {
		t.Fatalf("stale edit got %d, want 409", status)
	}
	if actual, _ := m.GetByID(old.ID); actual == nil || actual.Metadata["note"] == note {
		t.Fatal("replacement was modified")
	}
}

func TestCredentialEditsRejectMalformedCondition(t *testing.T) {
	h, m, register := editFixture(t)
	a := register("selection.json", "account")
	for _, invalid := range []any{nil, "", " ", false, 42} {
		w := submitCredentialChange(t, h.PatchAuthFileStatus, http.MethodPatch, map[string]any{"name": a.ID, "credential_revision": invalid, "disabled": true})
		if w.Code != http.StatusBadRequest {
			t.Fatalf("malformed condition: %d", w.Code)
		}
	}
	for _, invalid := range []any{nil, "", map[string]string{"missing": "test"}} {
		w := submitCredentialChange(t, h.DeleteAuthFile, http.MethodDelete, map[string]any{"names": []string{a.ID}, "credential_revisions": invalid})
		if w.Code != http.StatusBadRequest {
			t.Fatalf("malformed selection: %d", w.Code)
		}
	}
	if installed, ok := m.GetByID(a.ID); !ok || installed.Disabled {
		t.Fatal("invalid precondition was ignored")
	}
}

// The revision is record ownership, not a digest of every field on disk.
func TestCredentialEditsAllowRenewalButNotARecreatedAccount(t *testing.T) {
	h, m, register := editFixture(t)
	old := register("renewal.json", "first")
	listed := old.ManagementEditRevision()
	if listed == "" {
		t.Fatal("missing selection revision")
	}
	next := old.Clone()
	next.Metadata["access_token"] = "example-only"
	next.Metadata["quota"] = "refreshed"
	installed, ok, err := m.UpdateIfCurrentSourceHash(t.Context(), old, next)
	if err != nil || !ok || installed.ManagementEditRevision() != listed {
		t.Fatal("renewal invalidated the selected credential")
	}
	w := submitCredentialChange(t, h.PatchAuthFileFields, http.MethodPatch, map[string]any{"name": old.ID, "credential_revision": listed, "note": "after renewal"})
	if w.Code != http.StatusOK {
		t.Fatalf("patch got %d", w.Code)
	}
	a, _ := m.GetByID(old.ID)
	if a.Metadata["note"] != "after renewal" || a.Metadata["access_token"] != "example-only" {
		t.Fatal("did not merge onto renewed content")
	}
	w = submitCredentialChange(t, h.PatchAuthFileStatus, http.MethodPatch, map[string]any{"name": old.ID, "credential_revision": listed, "disabled": true})
	if w.Code != http.StatusOK {
		t.Fatalf("disable got %d", w.Code)
	}
	a, _ = m.GetByID(old.ID)
	if !a.Disabled || a.ManagementEditRevision() != listed {
		t.Fatal("ordinary edit changed record ownership")
	}
	second := register(old.ID, "first")
	if second.ManagementEditRevision() == listed {
		t.Fatal("a new installation inherited a pending edit")
	}
	data, err := os.ReadFile(second.Attributes["path"])
	if err != nil {
		t.Fatal(err)
	}
	w = submitCredentialChange(t, h.PutAuthFileContent, http.MethodPut, map[string]any{"name": old.ID, "credential_revision": listed, "original": json.RawMessage(data), "content": json.RawMessage(data)})
	if w.Code != http.StatusConflict {
		t.Fatalf("stale content got %d", w.Code)
	}
	var issue credentialProblem
	if err := json.Unmarshal(w.Body.Bytes(), &issue); err != nil || issue.Category != "credential_changed" {
		t.Errorf("missing content conflict category %q", issue.Category)
	}
}

func TestCredentialEditsSelectionRevisionAndDeletePreflight(t *testing.T) {
	h, m, register := editFixture(t)
	first := register("first.json", "one")
	second := register("second.json", "two")
	versions := map[string]string{first.ID: first.ManagementEditRevision(), second.ID: second.ManagementEditRevision()}
	names := []string{first.ID, second.ID}
	w := submitCredentialChange(t, h.ListAuthFileSelection, http.MethodGet, nil)
	var result struct {
		Files []struct {
			Name     string `json:"name"`
			Revision string `json:"credential_revision"`
		} `json:"files"`
	}
	if json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result.Files) != len(names) {
		t.Fatalf("selection got %d, %d files", w.Code, len(result.Files))
	}
	for _, file := range result.Files {
		if file.Revision == "" || versions[file.Name] != file.Revision {
			t.Error("selection and listing have different owners")
		}
	}
	fresh := register(second.ID, "new")
	for _, test := range []struct {
		versions map[string]string
		want     int
	}{
		{map[string]string{first.ID: versions[first.ID]}, http.StatusBadRequest},
		{versions, http.StatusMultiStatus},
	} {
		w = submitCredentialChange(t, h.DeleteAuthFile, http.MethodDelete, map[string]any{"names": names, "credential_revisions": test.versions})
		if w.Code != test.want {
			t.Errorf("invalid selection got %d, want %d", w.Code, test.want)
		}
		for _, name := range names {
			if _, ok := m.GetByID(name); !ok {
				t.Fatal("partial removal during preflight")
			}
		}
	}
	versions[second.ID] = fresh.ManagementEditRevision()
	w = submitCredentialChange(t, h.DeleteAuthFile, http.MethodDelete, map[string]any{"names": names, "credential_revisions": versions})
	if w.Code != http.StatusOK {
		t.Fatalf("valid selection returned %d", w.Code)
	}
	for _, name := range names {
		if a, ok := m.GetByID(name); ok && !a.Disabled {
			t.Fatalf("removal did not retire %q", name)
		}
	}
}

func submitCredentialChange(t *testing.T, handler gin.HandlerFunc, method string, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)
	ctx.Request = httptest.NewRequest(method, "/auth-files", bytes.NewReader(b))
	ctx.Request.Header.Set("Content-Type", "application/json")
	handler(ctx)
	return w
}

func TestCredentialEditsBindSubmittedChangesToTheListedRecord(t *testing.T) {
	for _, operation := range []string{"fields", "status", "delete", "batch"} {
		t.Run(operation, func(t *testing.T) {
			h, m, register := editFixture(t)
			old := register("editor.json", "first")
			revision, _ := h.credentialView().buildAuthFileEntry(old)["credential_revision"].(string)
			if revision == "" {
				t.Error("missing revision on file entry")
				revision = "previous"
			}
			fresh := register(old.ID, "replacement")
			var w *httptest.ResponseRecorder
			expected := http.StatusConflict
			switch operation {
			case "fields":
				w = submitCredentialChange(t, h.PatchAuthFileFields, http.MethodPatch, map[string]any{"name": old.ID, "credential_revision": revision, "note": "stale"})
			case "status":
				w = submitCredentialChange(t, h.PatchAuthFileStatus, http.MethodPatch, map[string]any{"name": old.ID, "credential_revision": revision, "disabled": true})
			case "delete":
				w = submitCredentialChange(t, h.DeleteAuthFile, http.MethodDelete, map[string]any{"names": []string{old.ID}, "credential_revisions": map[string]string{old.ID: revision}})
			case "batch":
				other := register("other.json", "other")
				r := h.credentialView().buildAuthFileEntry(other)["credential_revision"]
				w = submitCredentialChange(t, h.PatchAuthFileFields, http.MethodPatch, map[string]any{"names": []string{old.ID, other.ID}, "credential_revisions": map[string]any{old.ID: revision, other.ID: r}, "fields": map[string]any{"note": "batch"}})
				expected = http.StatusMultiStatus
				if actual, _ := m.GetByID(other.ID); actual == nil || actual.Metadata["note"] != "batch" {
					t.Error("valid batch entry was skipped")
				}
			}
			if w.Code != expected {
				t.Errorf("%s returned %d, want %d", operation, w.Code, expected)
			}
			var issue struct {
				Category string `json:"error_category"`
				Failed   []struct {
					Name     string `json:"name"`
					Category string `json:"error_category"`
				} `json:"failed"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &issue); err != nil {
				t.Fatal(err)
			}
			if expected == http.StatusMultiStatus {
				if len(issue.Failed) != 1 || issue.Failed[0].Name != old.ID || issue.Failed[0].Category != "credential_changed" {
					t.Errorf("missing conflict on failed item: %+v", issue.Failed)
				}
			} else if issue.Category != "credential_changed" {
				t.Errorf("unexpected edit conflict category %q", issue.Category)
			}
			if a, _ := m.GetByID(old.ID); a == nil || a.Disabled || a.Metadata["note"] != nil {
				t.Error("replacement changed")
			}
			if _, err := os.Stat(fresh.Attributes["path"]); err != nil {
				t.Errorf("replacement not preserved: %v", err)
			}
		})
	}
}
