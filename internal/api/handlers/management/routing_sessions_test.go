package management

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	auth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestRoutingSessionBindings(t *testing.T) {
	s := auth.NewSessionAffinitySelector(nil)
	t.Cleanup(s.Stop)
	m := auth.NewManager(nil, s, nil)
	h := NewHandlerWithoutConfigFilePath(nil, m)
	t.Cleanup(func() { _ = h.Shutdown(t.Context()) })
	if _, err := m.Register(t.Context(), &auth.Auth{ID: "private-credential", Provider: "test"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"private::one", "private::two"} {
		s.BindSession(t.Context(), "test", "model", core.Options{Headers: http.Header{"Session-Id": {id}}}, "private-credential")
	}
	request := func(url, body string, want int) string {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", url, strings.NewReader(body))
		if body == "" {
			h.GetRoutingSessionBindings(c)
		} else {
			h.UnbindRoutingSession(c)
		}
		if w.Code != want || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("code=%d, body=%s", w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	var result struct {
		Items   []auth.SessionBinding
		Total   int
		Enabled bool
	}
	if err := json.Unmarshal([]byte(request("/?page_size=1", "", 200)), &result); err != nil || !result.Enabled || result.Total != 2 || len(result.Items) != 1 || result.Items[0].Model != "model" {
		t.Fatalf("%+v %v", result, err)
	}
	request("/?page_size=201", "", 400)
	request("/", "{}", 400)
	request("/", `{"session_id":"s","auth_index":"a"}`, 400)
	item := result.Items[0]
	for _, body := range []string{`{"session_id":"` + item.SessionID + `"}`, `{"auth_index":"` + item.AuthIndex + `"}`} {
		if request("/", body, 200) != `{"removed":1}` || request("/", body, 200) != `{"removed":0}` {
			t.Fatal("unbind is not idempotent")
		}
	}
	m.SetSelector(&auth.RoundRobinSelector{})
	if body := request("/", "", 200); !strings.Contains(body, `"enabled":false`) || !strings.Contains(body, `"items":[]`) {
		t.Fatal(body)
	}
}

func TestRoutingSessionLookupBeforePagination(t *testing.T) {
	selector := auth.NewSessionAffinitySelector(nil)
	t.Cleanup(selector.Stop)
	m := auth.NewManager(nil, selector, nil)
	h := NewHandlerWithoutConfigFilePath(nil, m)
	t.Cleanup(func() { _ = h.Shutdown(t.Context()) })
	for i := range 15 {
		id := fmt.Sprintf("hidden-id-%d", i)
		key := fmt.Sprintf("item-%02d", i)
		a := &auth.Auth{ID: id, Provider: "codex", FileName: key + ".json", Label: "Work", Metadata: map[string]any{"email": key + "@example.org", "access_token": "secret-fixture"}, Attributes: map[string]string{"config_usage_index": key, "priority": "5"}}
		if _, err := m.Register(auth.WithSkipPersist(t.Context()), a); err != nil {
			t.Fatal(err)
		}
		selector.BindSession(t.Context(), "codex", "model-"+key, core.Options{Headers: http.Header{"Session-Id": {"hidden-session-" + key}}}, id)
	}
	type result struct {
		Items []auth.SessionBinding
		Names map[string]auth.CredentialDisplay
		Total int
	}
	get := func(search, index string, page int) result {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", fmt.Sprintf("/?page=%d&page_size=2&search=%s&auth_index=%s", page, url.QueryEscape(search), index), nil)
		h.GetRoutingSessionBindings(c)
		var r result
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &r) != nil || strings.Contains(w.Body.String(), "hidden-") || strings.Contains(w.Body.String(), "secret-fixture") {
			t.Fatal(w.Body.String())
		}
		return r
	}
	if r := get("work", "", 3); r.Total != 15 || len(r.Items) != 2 || len(r.Names) != 2 {
		t.Fatalf("unbounded page: %+v", r)
	}
	for _, term := range []string{"ITEM-13@example.ORG", "item-13.json", "model-item-13", "item-13"} {
		r := get(term, "", 1)
		if r.Total != 1 || r.Items[0].AuthIndex != "item-13" || r.Names["item-13"].Priority != 5 {
			t.Fatalf("term %q: %+v", term, r)
		}
	}
	if r := get("item-13", "item-04", 1); r.Total != 0 || len(r.Names) != 1 || r.Names["item-04"].Name != "Work" {
		t.Fatalf("scope: %+v", r)
	}
	handle := get("item-13", "", 1).Items[0].SessionID
	n, err := strconv.ParseUint(handle[strings.LastIndexByte(handle, '.')+1:], 16, 64)
	if err != nil {
		t.Fatal(err)
	}
	if r := get("#"+strconv.FormatUint(n, 10), "", 1); r.Total != 1 || r.Items[0].SessionID != handle {
		t.Fatalf("binding number: %+v", r)
	}
	if m.UnbindSession(handle, "") != 1 || get("work", "", 1).Total != 14 {
		t.Fatal("wrong unbind count")
	}
}
