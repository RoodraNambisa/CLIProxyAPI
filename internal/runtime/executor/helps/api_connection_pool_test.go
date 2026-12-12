package helps

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func poolFixture(id string) *auth.Auth {
	return &auth.Auth{ID: id, Provider: "claude", ProxyURL: "direct", Attributes: map[string]string{"config_kind": "claude", "api_key": "fixture", config.APIConnectionPoolAttribute: "2:300000000000"}}
}

func TestAPIConnectionPoolReuseAndRelease(t *testing.T) {
	defer closeCredentialPools("")
	resume := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.RemoteAddr)
		if r.URL.Path == "/stream" {
			w.(http.Flusher).Flush()
			<-resume
			_, _ = io.WriteString(w, "done")
		}
	}))
	defer server.Close()
	a, b := poolFixture("a"), poolFixture("b")
	get := func(cred *auth.Auth) string {
		t.Helper()
		resp, err := NewProxyAwareHTTPClient(t.Context(), nil, cred, 0).Get(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	first := get(a)
	if first != get(a) || first == get(b) {
		t.Fatal("key reuse or isolation failed")
	}
	a.Attributes["api_key"] = "rotated"
	if get(a) == first {
		t.Fatal("rotated key reused a socket")
	}
	first = get(a)
	CloseProxyTransportCachesForAuth("a")
	if get(a) == first {
		t.Fatal("evicted socket reused")
	}
	a.Attributes[config.APIConnectionPoolAttribute] = "0:0"
	if get(a) == get(a) {
		t.Fatal("disabled keep-alive reused a socket")
	}
	stream, err := NewProxyAwareHTTPClient(t.Context(), nil, b, 0).Get(server.URL + "/stream")
	if err != nil {
		t.Fatal(err)
	}
	CloseUnscopedProxyTransportCaches()
	close(resume)
	tail, err := io.ReadAll(stream.Body)
	_ = stream.Body.Close()
	if err != nil || len(tail) < 4 || string(tail[len(tail)-4:]) != "done" {
		t.Fatalf("eviction interrupted stream: %v", err)
	}
}

func TestAPIConnectionPoolIsolation(t *testing.T) {
	defer closeCredentialPools("")
	a := poolFixture("credential")
	a.ProxyURL = "http://user:one@proxy.invalid"
	first := NewProxyAwareHTTPClient(t.Context(), nil, a, 0).Transport
	a.ProxyURL = "http://user:two@proxy.invalid"
	second := NewProxyAwareHTTPClient(t.Context(), nil, a, 0).Transport
	if first == second || !first.(*credentialTransport).retired.Load() {
		t.Fatal("proxy credentials not isolated")
	}
	if second == NewProxyAwareHTTP1Client(t.Context(), nil, a, 0).Transport {
		t.Fatal("protocol crossover")
	}
	h2 := NewUtlsHTTPClient(nil, a, 0).Transport.(*fallbackRoundTripper).utls
	if h2 != NewUtlsHTTPClient(nil, a, 0).Transport.(*fallbackRoundTripper).utls || h2 == second {
		t.Fatal("Claude pool not isolated")
	}
	a.ProxyURL = ""
	injected := &http.Transport{}
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", injected)
	if NewProxyAwareHTTPClient(ctx, nil, a, 0).Transport != injected {
		t.Fatal("injected transport replaced")
	}
	for i := range maxCredentialTransports + 3 {
		apiTransport(poolFixture(fmt.Sprint(i)), "direct", standardHTTP)
	}
	credentialPools.Lock()
	defer credentialPools.Unlock()
	if len(credentialPools.entries) != maxCredentialTransports || !second.(*credentialTransport).retired.Load() {
		t.Fatal("cache not bounded")
	}
}

func BenchmarkAPIConnectionPoolDisabled(b *testing.B) {
	a := poolFixture("old")
	delete(a.Attributes, config.APIConnectionPoolAttribute)
	b.ReportAllocs()
	for b.Loop() {
		if apiTransport(a, "direct", standardHTTP) != nil {
			b.Fatal("unexpected pool")
		}
	}
}
