package management

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

func TestRoutingCredentialOptionsAreProviderNeutralAndSecretFree(t *testing.T) {
	m := auth.NewManager(nil, nil, nil)
	for _, provider := range []string{"codex", "xai", "claude", "chatgpt-web", "custom-compat"} {
		_, err := m.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{ID: provider, FileName: provider + ".json", Provider: provider, Attributes: map[string]string{"priority": "3", "api_key": "NEVER-EXPOSE"}, Metadata: map[string]any{"access_token": "NEVER-EXPOSE", "refresh_token": "NEVER-EXPOSE"}})
		if err != nil {
			t.Fatal(err)
		}
	}
	h := &Handler{authManager: m, settings: configurationStore{draft: &config.Config{}}}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/routing/credential-options", nil)
	h.GetRoutingCredentialOptions(c)
	if w.Code != 200 || len(gjson.Get(w.Body.String(), "credentials").Array()) != 5 || strings.Contains(w.Body.String(), "NEVER-EXPOSE") {
		t.Fatalf("bad options: %s", w.Body.String())
	}
	for _, item := range gjson.Get(w.Body.String(), "credentials").Array() {
		a, _ := m.GetByID(item.Get("provider").String())
		if item.Get("id").String() != a.Index || item.Get("priority").Int() != 3 {
			t.Fatal("picker did not use stable identity or effective priority")
		}
	}
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	h.Settings().GetRoutingPriorityOverrides(c)
	if !gjson.Get(w.Body.String(), "features.credential_request_limits").Bool() {
		t.Fatal("save capability missing")
	}
}

func TestRoutingCredentialDirectoryPagesAndIdentities(t *testing.T) {
	h, m, dir := newAuthFilesPaginationTestHandler(t, false)
	registerAuthFilesPaginationTestAuth(t, m, dir, "visible.json", "codex", true, "", 8, true, "")
	add := func(id, label, key string) {
		_, err := m.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{
			ID: "internal-" + id, Provider: "codex", Label: label,
			Attributes: map[string]string{"config_id": "managed-" + id, "config_usage_index": key, "priority": "-5", "api_key": "cannot-appear"},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	add("a", "Team B", "team-1")
	add("b", "Team A", "team-2")
	add("c", "Team C", "shared")
	add("d", "Team C", "shared")
	request := func(body string, code int) string {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/routing/credential-options", strings.NewReader(body))
		h.LookupRoutingCredentials(c)
		r := w.Body.String()
		if w.Code != code || w.Header().Get("Cache-Control") != "no-store" || !json.Valid([]byte(r)) || strings.Contains(r, dir) || strings.Contains(r, "internal-") || strings.Contains(r, "cannot-appear") || strings.Contains(r, "shared") {
			t.Fatalf("code=%d body=%s", w.Code, r)
		}
		return r
	}
	for i, want := range []string{"team-2", "team-1"} {
		body := request(fmt.Sprintf(`{"page":%d,"page_size":1,"search":"tEaM"}`, i+1), 200)
		if gjson.Get(body, "indexes.0").String() != want || gjson.Get(body, "total").Int() != 2 || len(gjson.Get(body, "names").Map()) != 1 || gjson.Get(body, "names."+want+".priority").Int() != -5 {
			t.Fatalf("page %d: %s", i+1, body)
		}
	}
	r := request(`{"page":1,"page_size":5,"search":"visible"}`, 200)
	if !strings.Contains(r, "visible.json") || !strings.Contains(r, `"disabled":true`) {
		t.Fatal(r)
	}
	r = request(`{"indexes":["team-1","shared","missing","team-1"]}`, 200)
	if gjson.Get(r, "names.team-1.name").String() != "Team B" || len(gjson.Get(r, "names").Map()) != 1 {
		t.Fatal(r)
	}
	r = request(`{"page":1,"page_size":5,"search":"team-2"}`, 200)
	if gjson.Get(r, "total").Int() != 1 {
		t.Fatal(r)
	}
	add("e", "Team D", "team-5")
	r = request(`{"page":1,"page_size":1,"search":"tEaM"}`, 200)
	if gjson.Get(r, "total").Int() != 3 {
		t.Fatalf("stale catalog: %s", r)
	}
	for _, body := range []string{`{}`, `{"page":1,"page_size":101}`, `{"indexes":[],"page":1}`, `{"indexes":["\u0000"]}`, `{"page":1,"page_size":1,"search":"\u0000"}`, `{"indexes":[` + strings.Repeat(`"abc",`, 200) + `"end"]}`} {
		request(body, 400)
	}
}
