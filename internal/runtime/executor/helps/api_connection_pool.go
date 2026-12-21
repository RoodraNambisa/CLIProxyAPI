package helps

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	"golang.org/x/net/http2"
)

type poolProtocol uint8

const (
	standardHTTP poolProtocol = iota
	forceHTTP1
	claudeHTTP2
	maxCredentialTransports = proxyutil.MaxPooledTransports
)

type poolKey struct {
	id       string
	protocol poolProtocol
}

type poolTransport interface {
	http.RoundTripper
	CloseIdleConnections()
}

type credentialTransport struct {
	poolTransport
	key     poolKey
	retired atomic.Bool
}

type credentialBody struct {
	io.ReadCloser
	owner *credentialTransport
}

func (b *credentialBody) Close() error {
	err := b.ReadCloser.Close()
	if b.owner.retired.Load() {
		b.owner.CloseIdleConnections()
	}
	return err
}

func (t *credentialTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.key.protocol == claudeHTTP2 {
		req = stripHTTP2ConnectionHeaders(req)
	}
	resp, err := t.poolTransport.RoundTrip(req)
	if err == nil && resp != nil && resp.Body != nil {
		resp.Body = &credentialBody{ReadCloser: resp.Body, owner: t}
	} else if t.retired.Load() {
		t.CloseIdleConnections()
	}
	return resp, err
}

func (t *credentialTransport) Retire() {
	t.retired.Store(true)
	t.CloseIdleConnections()
}

var credentialProtocols = [...]string{"api-http", "api-http1", "api-claude-http2"}

func apiTransport(a *auth.Auth, raw string, protocol poolProtocol) http.RoundTripper {
	if a == nil || a.ID == "" {
		return nil
	}
	policy := a.Attributes[config.APIConnectionPoolAttribute]
	if policy == "" || a.Attributes["config_kind"] == "" {
		return nil
	}
	countText, idleText, ok := strings.Cut(policy, ":")
	count, errCount := strconv.Atoi(countText)
	nanos, errIdle := strconv.ParseInt(idleText, 10, 64)
	idle := time.Duration(nanos)
	if !ok || errCount != nil || errIdle != nil || count < 0 || count > 100 || idle < 0 || idle > time.Hour {
		return nil
	}
	key := poolKey{a.ID, protocol}
	route := raw
	if raw == "" {
		route = environmentProxySignature()
	}
	identity := sha256.Sum256([]byte(strings.Join([]string{a.RuntimeInstanceID(), a.Provider, a.Attributes["api_key"], a.Attributes["base_url"], a.EffectiveProxyBindingID(), route, policy}, "\x00")))
	build := func() proxyutil.IdleTransport {
		transport := buildAPITransport(raw, protocol, idle, count)
		if transport == nil {
			return nil
		}
		return &credentialTransport{poolTransport: transport, key: key}
	}
	var tr proxyutil.IdleTransport
	if count == 0 || idle == 0 || a.RuntimeInstanceRetired() {
		tr = build()
		if t, ok := tr.(*credentialTransport); ok {
			t.retired.Store(true)
		}
	} else {
		key := proxyutil.TransportKey{AuthID: a.ID, Protocol: credentialProtocols[protocol]}
		tr = poolFor(a).Acquire(key, identity, build)
	}
	if tr == nil {
		return proxyConfigurationErrorTransport{err: &proxyConfigurationError{proxy: proxyutil.MaskProxyURL(raw)}}
	}
	return tr
}

func buildAPITransport(raw string, protocol poolProtocol, idle time.Duration, count int) poolTransport {
	if protocol == claudeHTTP2 {
		// HTTP/2 multiplexes streams. Use its idle-only cleanup so one failed
		// stream cannot tear down another on the same credential.
		return &http2.Transport{IdleConnTimeout: idle, DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			return DialChromeUTLSContext(ctx, network, addr, host, raw, "")
		}}
	}
	var tr *http.Transport
	if raw != "" {
		tr = buildProxyTransport(raw)
		if tr == nil {
			return nil
		}
	} else {
		if base, ok := http.DefaultTransport.(*http.Transport); ok {
			tr = base.Clone()
		} else {
			tr = &http.Transport{}
		}
		tr.Proxy = environmentProxyFunc()
	}
	if protocol == forceHTTP1 {
		tr = cloneTransportWithHTTP1(tr)
	}
	tr.DisableKeepAlives = count == 0 || idle == 0
	tr.MaxIdleConnsPerHost = count
	tr.MaxIdleConns = count
	tr.IdleConnTimeout = idle
	return tr
}
