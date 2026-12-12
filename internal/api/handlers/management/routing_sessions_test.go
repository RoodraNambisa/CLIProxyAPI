package management

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
