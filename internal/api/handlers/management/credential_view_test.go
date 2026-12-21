package management

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestCredentialViewDoesNotReusePeerProxyCheck(t *testing.T) {
	h, manager, dir := newAuthFilesPaginationTestHandler(t, true)
	registerAuthFilesPaginationTestAuth(t, manager, dir, "one.json", "codex", false, "", 0, false, "free")
	auth := &coreauth.Auth{ID: "one.json", ProxyURL: "direct"}
	route := h.credentialView().authFileProxyRoute(auth, authFileRuntimeSummary{})
	now := time.Now()
	route.CheckedAt = &now
	route.IP = "203.0.113.18"
	h.credentialView().binding.checks.store(route)
	if h.credentialView().authFileProxyRoute(auth, authFileRuntimeSummary{}).IP == "" {
		t.Fatal("same owner lost current measurement")
	}
	_ = h.credentialView().cachedAuthFileRecords(authFilesListQuery{})
	h.SetAuthManager(coreauth.NewManagerWithIsolatedModels(nil, nil, nil))
	if got := h.credentialView().authFileProxyRoute(auth, authFileRuntimeSummary{}); got.IP != "" || got.ID == route.ID {
		t.Error("another manager inherited a cached route")
	}
	if len(h.credentialView().binding.pages.records) > 0 {
		t.Error("handler retained catalog from previous manager")
	}
}

func TestCredentialRouteTracksOnlyInheritedEnvironment(t *testing.T) {
	var checks authFileProxyChecks
	t.Setenv("NO_PROXY", "first.example.invalid")
	explicit := checks.routeID(false, "fixture", "direct")
	inherited := checks.routeID(true, "fixture", "inherit")
	t.Setenv("NO_PROXY", "second.example.invalid")
	if checks.routeID(false, "fixture", "direct") != explicit || checks.routeID(true, "fixture", "inherit") == inherited {
		t.Error("environment change invalidated the wrong route")
	}
}

func TestCredentialViewReleasesResultsOnReplacement(t *testing.T) {
	h, manager, register := editFixture(t)
	defer h.Shutdown(t.Context())
	first := register("fixture.json", "first")
	view := h.credentialView()
	route := view.authFileProxyRoute(first, authFileRuntimeSummary{})
	now := time.Now()
	route.IP = "203.0.113.8"
	route.CheckedAt = &now
	view.binding.checks.store(route)
	second := register("fixture.json", "second")
	if check := h.credentialView().authFileProxyRoute(second, authFileRuntimeSummary{}); check.IP != "" || check.ID == route.ID {
		t.Error("same-name replacement inherited previous result")
	}
	store, _ := manager.CredentialStoreSnapshot()
	manager.SetStore(store)
	current := h.credentialView()
	if current.binding == view.binding {
		t.Fatal("rebound store reused view")
	}
	_ = view.cachedAuthFileRecords(authFilesListQuery{})
	if len(current.binding.pages.records) > 0 {
		t.Error("retired view repopulated active page")
	}
}

func TestCredentialProxyCheckRefusesRetiredResult(t *testing.T) {
	manager := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	h := &Handler{authManager: manager}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		h.SetAuthManager(coreauth.NewManagerWithIsolatedModels(nil, nil, nil))
		h.SetAuthManager(manager)
		_, _ = w.Write([]byte("ip=203.0.113.19\nloc=JP\n"))
	}))
	defer proxy.Close()
	previous := proxyTraceURL
	proxyTraceURL = "http://proxy-check.invalid/cdn-cgi/trace"
	defer func() { proxyTraceURL = previous }()
	_, err := manager.Register(t.Context(), &coreauth.Auth{Provider: "codex", ID: "one.json", FileName: "one.json", ProxyURL: proxy.URL})
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/auth-files/proxy/check", strings.NewReader(`{"name":"one.json"}`))
	h.CheckAuthFileProxy(c)
	if w.Code != http.StatusConflict || len(h.credentialView().binding.checks.results) > 0 {
		t.Fatalf("retired proxy result status=%d, cache=%d", w.Code, len(h.credentialView().binding.checks.results))
	}
}
