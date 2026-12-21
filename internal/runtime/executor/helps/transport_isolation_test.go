package helps

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestManagerTransportPoolsDoNotCrossCredentialNamespaces(t *testing.T) {
	defer CloseAllProxyTransportCaches()
	for _, kind := range []string{"api", "explicit", "shared", "environment", "direct"} {
		t.Run(kind, func(t *testing.T) {
			setEnvironmentProxy(t, "")
			first := auth.NewManagerWithIsolatedModels(nil, nil, nil)
			second := auth.NewManager(nil, nil, nil)
			defer first.CloseExecutors()
			defer second.CloseExecutors()
			a := poolFixture("shared-id")
			if kind != "api" {
				a.Attributes = nil
			}
			if kind == "environment" || kind == "direct" || kind == "shared" {
				a.ProxyURL = ""
			}
			if kind == "environment" {
				setEnvironmentProxy(t, "http://example.invalid:8080")
			}
			left, err := first.Register(t.Context(), a.Clone())
			if err != nil {
				t.Fatal(err)
			}
			right, err := second.Register(t.Context(), a.Clone())
			if err != nil {
				t.Fatal(err)
			}
			transport := func(a *auth.Auth) http.RoundTripper {
				if kind == "shared" {
					return NewProxyAwareHTTPClient(t.Context(), &config.Config{SDKConfig: config.SDKConfig{ProxyURL: "direct"}}, a, 0).Transport
				}
				return NewProxyAwareHTTP1Client(t.Context(), nil, a, 0).Transport
			}
			one, two := transport(left), transport(right)
			if one == nil || two == nil || one == two {
				t.Error("two managers share the same transport")
			}
			if transport(left.Clone()) != one || transport(right.Clone()) != two {
				t.Error("a peer replaced the active pool")
			}
			if err = first.CloseExecutors(); err != nil {
				t.Fatal(err)
			}
			if transport(right) != two {
				t.Error("peer shutdown affected a live manager")
			}
			if transport(left) == one || transport(left) == transport(left) {
				t.Error("late request reused a closed pool")
			}
		})
	}
}

func TestPeerShutdownKeepsLiveSocketAndPool(t *testing.T) {
	resumed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Peer", r.RemoteAddr)
		w.WriteHeader(http.StatusOK)
		if r.URL.Path == "/stream" {
			w.(http.Flusher).Flush()
			select {
			case <-resumed:
			case <-r.Context().Done():
				return
			}
		}
		_, _ = io.WriteString(w, "done")
	}))
	defer server.Close()
	first := auth.NewManager(nil, nil, nil)
	second := auth.NewManager(nil, nil, nil)
	defer first.CloseExecutors()
	defer second.CloseExecutors()
	install := func(m *auth.Manager) *auth.Auth {
		a, err := m.Register(t.Context(), poolFixture("shared"))
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	a, b := install(first), install(second)
	request := func(a *auth.Auth, path string) *http.Response {
		resp, err := NewProxyAwareHTTPClient(t.Context(), nil, a, 5*time.Second).Get(server.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	finish := func(r *http.Response) string {
		defer r.Body.Close()
		data, err := io.ReadAll(r.Body)
		if err != nil || string(data) != "done" {
			t.Fatal("response interrupted")
		}
		return r.Header.Get("Peer")
	}
	live := request(a, "/stream")
	defer live.Body.Close()
	peer := finish(request(b, "/"))
	if err := first.CloseExecutors(); err != nil {
		t.Fatal(err)
	}
	close(resumed)
	if finish(live) == peer {
		t.Fatal("different managers shared a socket")
	}
	if finish(request(b, "/")) != peer {
		t.Fatal("peer's idle socket was closed")
	}
}
