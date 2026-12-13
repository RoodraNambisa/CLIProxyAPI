package helps

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func enableTestServerPools(t *testing.T) {
	t.Helper()
	previous := serverTransport.Load()
	EnableServerTransportPools()
	t.Cleanup(func() { serverTransport.Store(previous) })
}

func TestEmbeddedClientPreservesHostTransport(t *testing.T) {
	setEnvironmentProxy(t, "")
	previous := serverTransport.Swap(nil)
	t.Cleanup(func() { serverTransport.Store(previous) })
	if client := NewProxyAwareHTTPClient(t.Context(), nil, nil, 0); client.Transport != nil {
		t.Fatal("embedded SDK bypassed host protocols")
	}
}

// Two synchronized waves exercise the same host with more than the
// net/http default of two idle sockets. No external services are involved.
func TestSharedUpstreamBurstReuse(t *testing.T) {
	enableTestServerPools(t)
	for _, env := range []bool{false, true} {
		name := "direct"
		if env {
			name = "environment"
		}
		t.Run(name, func(t *testing.T) {
			CloseAllProxyTransportCaches()
			t.Cleanup(CloseAllProxyTransportCaches)
			setEnvironmentProxy(t, "")
			if env {
				t.Setenv("HTTP_PROXY", "http://proxy.invalid:8080")
				t.Setenv("NO_PROXY", "127.0.0.1")
			}
			const parallel = 12
			var connections atomic.Int32
			var calls atomic.Int32
			var gates [2]chan struct{}
			gates[0], gates[1] = make(chan struct{}), make(chan struct{})
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				index := calls.Add(1) - 1
				wave := index / parallel
				if wave > 1 {
					t.Error("unexpected replay")
					return
				}
				if (index+1)%parallel == 0 {
					close(gates[wave])
				}
				select {
				case <-gates[wave]:
				case <-r.Context().Done():
					return
				}
				_, _ = io.WriteString(w, "ok")
			}))
			srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					connections.Add(1)
				}
			}
			srv.Start()
			defer srv.Close()
			for range 2 {
				var wg sync.WaitGroup
				for range parallel {
					wg.Go(func() {
						c := NewProxyAwareHTTPClient(t.Context(), nil, nil, 5*time.Second)
						resp, err := c.Get(srv.URL)
						if err != nil {
							t.Error(err)
							return
						}
						body, err := io.ReadAll(resp.Body)
						if errClose := resp.Body.Close(); errClose != nil || err != nil || string(body) != "ok" {
							t.Errorf("bad response %v %v", err, errClose)
						}
					})
				}
				wg.Wait()
			}
			if got := connections.Load(); got != parallel {
				t.Fatalf("opened %d sockets, expected reuse of %d", got, parallel)
			}
		})
	}
}

func TestSharedUpstreamPoolOnlyTunesDefaults(t *testing.T) {
	enableTestServerPools(t)
	setEnvironmentProxy(t, "")
	CloseAllProxyTransportCaches()
	t.Cleanup(CloseAllProxyTransportCaches)
	std := serverTransport.Load()
	if std == nil {
		t.Skip("custom process transport")
	}
	original := std.MaxIdleConnsPerHost
	tr := NewProxyAwareHTTPClient(t.Context(), nil, nil, 0).Transport.(*http.Transport)
	if tr == std || tr.MaxIdleConnsPerHost <= 2 || tr.MaxIdleConns < tr.MaxIdleConnsPerHost || tr.MaxConnsPerHost != std.MaxConnsPerHost || tr.IdleConnTimeout != std.IdleConnTimeout || std.MaxIdleConnsPerHost != original {
		t.Fatal("shared tuning changed the process transport or its active limits")
	}
	h1 := NewProxyAwareHTTP1Client(t.Context(), nil, nil, 0).Transport.(*http.Transport)
	if h1 == tr || h1.MaxIdleConnsPerHost != tr.MaxIdleConnsPerHost || h1.ForceAttemptHTTP2 {
		t.Fatal("shared HTTP/1 pool not independent")
	}
	custom := std.Clone()
	custom.MaxIdleConnsPerHost = 3
	if sharedUpstreamTransport(std, custom).MaxIdleConnsPerHost != 3 {
		t.Fatal("overwrote explicit per-host settings")
	}
	a := poolFixture("custom-pool")
	a.Attributes[config.APIConnectionPoolAttribute] = "1:60000000000"
	explicit := NewProxyAwareHTTPClient(t.Context(), nil, a, 0).Transport.(*credentialTransport).poolTransport.(*http.Transport)
	if explicit.MaxIdleConnsPerHost != 1 || explicit.IdleConnTimeout != time.Minute {
		t.Fatal("overrode credential configuration")
	}
	CloseUnscopedProxyTransportCaches()
	if NewProxyAwareHTTPClient(t.Context(), nil, nil, 0).Transport == tr {
		t.Fatal("stale pool retained")
	}
}

func TestStandaloneClearedProxyHasNoStaleEnvironmentFallback(t *testing.T) {
	enableTestServerPools(t)
	CloseAllProxyTransportCaches()
	t.Cleanup(CloseAllProxyTransportCaches)
	setEnvironmentProxy(t, "http://fixture.invalid:9999")
	req, err := http.NewRequest("GET", "https://fixture.invalid/models", nil)
	if err != nil {
		t.Fatal(err)
	}
	client := NewProxyAwareHTTPClient(t.Context(), nil, nil, 0)
	tr := client.Transport.(*http.Transport)
	if target, err := tr.Proxy(req); err != nil || target == nil {
		t.Fatal("environment was not selected")
	}
	setEnvironmentProxy(t, "")
	for _, direct := range []*http.Transport{
		NewProxyAwareHTTPClient(t.Context(), nil, nil, 0).Transport.(*http.Transport),
		NewProxyAwareHTTP1Client(t.Context(), nil, nil, 0).Transport.(*http.Transport),
		NewDirectHTTP1Transport(),
	} {
		if direct.Proxy != nil {
			t.Fatal("stale process proxy can reappear on a direct request")
		}
	}
}
