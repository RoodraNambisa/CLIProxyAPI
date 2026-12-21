package executor

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestAntigravityHTTP1FollowsManagerLifetime(t *testing.T) {
	for _, key := range []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"} {
		t.Setenv(key, "")
	}
	fixture := func() (*auth.Manager, *auth.Auth) {
		m := auth.NewManagerWithIsolatedModels(nil, nil, nil)
		t.Cleanup(func() { _ = m.CloseExecutors() })
		a, err := m.Register(auth.WithSkipPersist(t.Context()), &auth.Auth{ID: "same", Provider: "antigravity"})
		if err != nil {
			t.Fatal(err)
		}
		return m, a
	}
	direct := func(a *auth.Auth) *http.Transport {
		tr, ok := newAntigravityHTTPClient(t.Context(), nil, a, 0).Transport.(*http.Transport)
		if !ok || tr == nil || tr.ForceAttemptHTTP2 {
			t.Fatal("missing HTTP/1.1 transport")
		}
		return tr
	}
	one, a := fixture()
	_, b := fixture()
	first, second := direct(a), direct(b)
	if first == second {
		t.Error("independent services shared a direct transport")
	}
	if first != direct(a.Clone()) || second != direct(b.Clone()) {
		t.Error("owner did not reuse connection pool")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Connection", r.RemoteAddr)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	connection := func(cred *auth.Auth) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := newAntigravityHTTPClient(t.Context(), nil, cred, 0).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.ProtoMajor != 1 || resp.Header.Get("X-Connection") == "" {
			t.Fatal("missing HTTP/1 connection")
		}
		return resp.Header.Get("X-Connection")
	}
	left, right := connection(a), connection(b)
	if left == right || connection(a) != left || connection(b) != right {
		t.Fatal("direct connections crossed owners or failed to reuse")
	}
	one.ResetSharedTransports()
	if connection(a) == left || connection(b) != right {
		t.Error("reset did not target just the retired pool")
	}
	if direct(a) == first || direct(b) != second {
		t.Error("reset crossed service ownership")
	}
	if err := one.CloseExecutors(); err != nil {
		t.Fatal(err)
	}
	if late := direct(a); !late.DisableKeepAlives || late == direct(a) {
		t.Error("closed owner cached another connection")
	}
	if direct(b) != second || second.DisableKeepAlives || connection(b) != right {
		t.Error("peer transport was invalidated")
	}
}
