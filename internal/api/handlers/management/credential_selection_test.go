package management

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCredentialSelectionGuardsRestoreAndCooldowns(t *testing.T) {
	h, m, register := editFixture(t)
	old := register("editor.json", "first")
	revision := old.ManagementEditRevision()
	fresh := register(old.ID, "second")
	fresh.Unavailable = true
	fresh.Quota.Exceeded = true
	var err error
	fresh, err = m.Update(t.Context(), fresh)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		operation gin.HandlerFunc
		body      map[string]any
	}{
		{h.RestoreAuthFile, map[string]any{"name": old.ID, "credential_revision": revision}},
		{h.ClearSelectedAuthCooldowns, map[string]any{"items": []any{map[string]any{"name": old.ID, "credential_revision": revision}}}},
	} {
		w := submitCredentialChange(t, tc.operation, http.MethodPost, tc.body)
		var issue credentialProblem
		if err := json.Unmarshal(w.Body.Bytes(), &issue); err != nil || w.Code != 409 || issue.Category != "credential_changed" {
			t.Errorf("stale action: %d %q", w.Code, issue.Category)
		}
	}
	if a, _ := m.GetByID(old.ID); !a.Quota.Exceeded {
		t.Error("cleared a replacement")
	}
	w := submitCredentialChange(t, h.ClearSelectedAuthCooldowns, http.MethodPost, map[string]any{"items": []any{map[string]any{"name": old.ID, "credential_revision": fresh.ManagementEditRevision()}}})
	if w.Code != 200 {
		t.Errorf("current action: %d %s", w.Code, w.Body.String())
	}
	if a, _ := m.GetByID(old.ID); a.Quota.Exceeded {
		t.Error("current credential was not updated")
	}
}

func TestQueuedCredentialBindsLegacyRequestsWithoutRetainingAuth(t *testing.T) {
	h, _, register := editFixture(t)
	op := h.credentialOperation()
	original := register("entry.json", "repeat")
	pending := queuedCredential{name: original.ID}
	pending.bind(&op)
	missing := queuedCredential{name: "future.json"}
	missing.bind(&op)
	if !pending.matches(original) {
		t.Fatal("a current selection must remain valid")
	}
	replacement := register(original.ID, "repeat")
	if pending.matches(replacement) {
		t.Fatal("recreated source inherited queued work")
	}
	if missing.matches(register("future.json", "later")) {
		t.Fatal("newly created file inherited a missing source")
	}
	explicit := queuedCredential{name: original.ID, revision: original.ManagementEditRevision()}
	explicit.bind(&op)
	if explicit.matches(replacement) {
		t.Fatal("explicit selection was overwritten on submission")
	}
}

func TestCooldownSelectionChecksWholeRequestBeforeWriting(t *testing.T) {
	h, m, register := editFixture(t)
	live := register("active.json", "one")
	live.Unavailable = true
	live.Quota.Exceeded = true
	live, err := m.Update(t.Context(), live)
	if err != nil {
		t.Fatal(err)
	}
	condition := map[string]any{"name": live.ID, "credential_revision": live.ManagementEditRevision()}
	for _, bad := range []map[string]any{
		{"name": live.ID, "credential_revision": "old"},
		{"name": "missing.json", "credential_revision": "old"},
		{"name": live.ID, "credential_revision": nil},
	} {
		w := submitCredentialChange(t, h.ClearSelectedAuthCooldowns, http.MethodPost, map[string]any{"items": []any{condition, bad}})
		expected := 409
		if bad["credential_revision"] == nil {
			expected = 400
		}
		if w.Code != expected {
			t.Fatalf("got %d, want %d", w.Code, expected)
		}
		if a, _ := m.GetByID(live.ID); !a.Quota.Exceeded {
			t.Fatal("a partial edit ran during validation")
		}
	}
}

func TestCredentialSelectionGuardsRelogin(t *testing.T) {
	h, m, register := editFixture(t)
	old := register("demo.json", "old")
	replacement := &coreauth.Auth{ID: old.ID, FileName: old.ID, Provider: "chatgpt-web", Attributes: old.Attributes, Metadata: map[string]any{"type": "chatgpt-web", "email": "sample@example.invalid"}}
	if _, err := m.Register(t.Context(), replacement); err != nil {
		t.Fatal(err)
	}
	for _, async := range []string{"", "?async=true"} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Params = gin.Params{{Key: "name", Value: old.ID}}
		c.Request = httptest.NewRequest(http.MethodPost, "/relogin"+async, nil)
		c.Request.Header.Set("X-CPA-Credential-Revision", old.ManagementEditRevision())
		h.ReloginChatGPTWebAuth(c)
		var problem credentialProblem
		if json.Unmarshal(w.Body.Bytes(), &problem) != nil || w.Code != 409 || problem.Category != "credential_changed" {
			t.Errorf("stale login %s: %d %q", async, w.Code, problem.Category)
		}
	}
}

func TestCredentialConversionMatchesQueuedSource(t *testing.T) {
	h, _, register := editFixture(t)
	old := register("one.json", "first")
	payload := func(body string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
		c.Request.Header.Set("Content-Type", "application/json")
		return c
	}
	for _, bad := range []string{"{}", "null", `{"other.json":"old"}`, `{"one.json":""}`, `{"one.json":"old","two.json":"new"}`} {
		body := `{"names":["one.json"],"credential_revisions":` + bad + "}"
		if _, err := readChatGPTWebConversionInputs(payload(body)); err == nil {
			t.Errorf("accepted incomplete map %s", bad)
		}
		if _, err := readCodexAgentIdentityConversionInputs(payload(body)); err == nil {
			t.Errorf("accepted incomplete map %s", bad)
		}
	}
	body := `{"names":["one.json"],"credential_revisions":{"one.json":"` + old.ManagementEditRevision() + `"}}`
	web, e1 := readChatGPTWebConversionInputs(payload(body))
	identity, e2 := readCodexAgentIdentityConversionInputs(payload(body))
	if e1 != nil || e2 != nil {
		t.Fatalf("valid selections: %v, %v", e1, e2)
	}
	register("one.json", "second")
	_, result := h.webCredentialWork().prepareWebConversionSource(t.Context(), web[0])
	if result.ErrorCategory != "source_changed" {
		t.Error("web copy did not check its queued source before processing")
	}
	converted := h.identityConversion().convertCodexAgentIdentity(t.Context(), "sample", 0, identity[0])
	if converted.ErrorCategory != "source_changed" {
		t.Error("mode change did not check its queued source before processing")
	}
}
