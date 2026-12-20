package helps

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"

	tls "github.com/refraction-networking/utls"
	"golang.org/x/net/http2"
)

// utlsRoundTripper implements http.RoundTripper using a Chrome-like uTLS
// ClientHello.
type utlsRoundTripper struct {
	mu                  sync.Mutex
	connections         map[string]*http2.ClientConn
	pending             map[string]chan struct{}
	explicitProxyURL    string
	useEnvironmentProxy bool
	helloID             tls.ClientHelloID
}

func newUtlsRoundTripper(proxyURL string, profile string, useEnvironmentProxy bool) *utlsRoundTripper {
	return &utlsRoundTripper{
		connections:         make(map[string]*http2.ClientConn),
		pending:             make(map[string]chan struct{}),
		explicitProxyURL:    strings.TrimSpace(proxyURL),
		useEnvironmentProxy: useEnvironmentProxy,
		helloID:             chromeHelloID(profile),
	}
}

func (t *utlsRoundTripper) getOrCreateConnection(ctx context.Context, cacheKey, host, addr, proxyURL string) (*http2.ClientConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		var stale *http2.ClientConn
		t.mu.Lock()
		if h2Conn, ok := t.connections[cacheKey]; ok {
			if h2Conn.CanTakeNewRequest() {
				t.mu.Unlock()
				return h2Conn, nil
			}
			delete(t.connections, cacheKey)
			stale = h2Conn
		}

		if done, ok := t.pending[cacheKey]; ok {
			t.mu.Unlock()
			closeHTTP2ClientConn(stale)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-done:
				continue
			}
		}

		done := make(chan struct{})
		t.pending[cacheKey] = done
		t.mu.Unlock()
		closeHTTP2ClientConn(stale)

		h2Conn, err := t.createConnection(ctx, host, addr, proxyURL)

		t.mu.Lock()
		delete(t.pending, cacheKey)
		if err == nil {
			t.connections[cacheKey] = h2Conn
		}
		close(done)
		t.mu.Unlock()

		if err != nil {
			return nil, err
		}
		return h2Conn, nil
	}
}

func (t *utlsRoundTripper) createConnection(ctx context.Context, host, addr, proxyURL string) (*http2.ClientConn, error) {
	dialer, err := buildUtlsContextDialerOrDirect(proxyURL)
	if err != nil {
		return nil, err
	}
	tlsConn, err := dialChromeUTLSWithDialer(ctx, dialer, "tcp", addr, host, t.helloID)
	if err != nil {
		return nil, err
	}

	tr := &http2.Transport{}
	h2Conn, err := tr.NewClientConn(tlsConn)
	if err != nil {
		tlsConn.Close()
		return nil, err
	}

	return h2Conn, nil
}

func (t *utlsRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	hostname := req.URL.Hostname()
	port := req.URL.Port()
	if port == "" {
		port = "443"
	}
	addr := net.JoinHostPort(hostname, port)
	proxyURL, err := t.proxyURLForRequest(req)
	if err != nil {
		return nil, err
	}
	cacheKey := utlsConnectionCacheKey(addr, proxyURL)

	h2Conn, err := t.getOrCreateConnection(req.Context(), cacheKey, hostname, addr, proxyURL)
	if err != nil {
		return nil, err
	}

	resp, err := h2Conn.RoundTrip(stripHTTP2ConnectionHeaders(req))
	if err != nil {
		t.mu.Lock()
		if cached, ok := t.connections[cacheKey]; ok && cached == h2Conn {
			delete(t.connections, cacheKey)
		}
		t.mu.Unlock()
		closeHTTP2ClientConn(h2Conn)
		return nil, err
	}

	return resp, nil
}

func closeHTTP2ClientConn(conn *http2.ClientConn) {
	if conn != nil {
		_ = conn.Close()
	}
}

// utlsHTTP1RoundTripper implements one-shot HTTPS requests using a Chrome-like
// uTLS ClientHello while forcing HTTP/1.1 ALPN.
type utlsHTTP1RoundTripper struct {
	explicitProxyURL    string
	useEnvironmentProxy bool
	helloID             tls.ClientHelloID
}

type codexNativeTLSHTTP1RoundTripper struct {
	explicitProxyURL    string
	useEnvironmentProxy bool
}

type orderedHeaderSpec struct {
	wireName string
	keys     []string
}

var codexHTTP1HeaderOrder = []orderedHeaderSpec{
	{wireName: "x-codex-beta-features", keys: []string{"x-codex-beta-features"}},
	{wireName: "x-codex-turn-metadata", keys: []string{"x-codex-turn-metadata"}},
	{wireName: "x-codex-window-id", keys: []string{"x-codex-window-id", "x-codex-window_id"}},
	{wireName: "x-client-request-id", keys: []string{"x-client-request-id"}},
	{wireName: "session-id", keys: []string{"session-id", "session_id"}},
	{wireName: "thread-id", keys: []string{"thread-id", "thread_id"}},
	{wireName: "accept", keys: []string{"accept"}},
	{wireName: "authorization", keys: []string{"authorization"}},
	{wireName: "chatgpt-account-id", keys: []string{"chatgpt-account-id"}},
	{wireName: "content-type", keys: []string{"content-type"}},
	{wireName: "originator", keys: []string{"originator"}},
	{wireName: "user-agent", keys: []string{"user-agent"}},
	{wireName: "version", keys: []string{"version"}},
	{wireName: "cookie", keys: []string{"cookie"}},
	{wireName: "host", keys: []string{"host"}},
	{wireName: "content-length", keys: []string{"content-length"}},
}

var codexWebsocketHeaderOrder = []orderedHeaderSpec{
	{wireName: "Host", keys: []string{"host"}},
	{wireName: "Connection", keys: []string{"connection"}},
	{wireName: "Upgrade", keys: []string{"upgrade"}},
	{wireName: "Sec-WebSocket-Version", keys: []string{"sec-websocket-version"}},
	{wireName: "Sec-WebSocket-Key", keys: []string{"sec-websocket-key"}},
	{wireName: "chatgpt-account-id", keys: []string{"chatgpt-account-id"}},
	{wireName: "authorization", keys: []string{"authorization"}},
	{wireName: "user-agent", keys: []string{"user-agent"}},
	{wireName: "originator", keys: []string{"originator"}},
	{wireName: "openai-beta", keys: []string{"openai-beta"}},
	{wireName: "version", keys: []string{"version"}},
	{wireName: "x-codex-beta-features", keys: []string{"x-codex-beta-features"}},
	{wireName: "x-codex-turn-metadata", keys: []string{"x-codex-turn-metadata"}},
	{wireName: "x-client-request-id", keys: []string{"x-client-request-id"}},
	{wireName: "session-id", keys: []string{"session-id", "session_id"}},
	{wireName: "thread-id", keys: []string{"thread-id", "thread_id"}},
	{wireName: "x-codex-window-id", keys: []string{"x-codex-window-id", "x-codex-window_id"}},
	{wireName: "sec-websocket-extensions", keys: []string{"sec-websocket-extensions"}},
}

func newUtlsHTTP1RoundTripper(proxyURL string, profile string, useEnvironmentProxy bool) *utlsHTTP1RoundTripper {
	return &utlsHTTP1RoundTripper{
		explicitProxyURL:    strings.TrimSpace(proxyURL),
		useEnvironmentProxy: useEnvironmentProxy,
		helloID:             chromeHelloID(profile),
	}
}

func newCodexNativeTLSHTTP1RoundTripper(proxyURL string, useEnvironmentProxy bool) *codexNativeTLSHTTP1RoundTripper {
	return &codexNativeTLSHTTP1RoundTripper{
		explicitProxyURL:    strings.TrimSpace(proxyURL),
		useEnvironmentProxy: useEnvironmentProxy,
	}
}

func (t *utlsHTTP1RoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, fmt.Errorf("utls http1: request is nil")
	}
	hostname := req.URL.Hostname()
	port := req.URL.Port()
	if port == "" {
		port = "443"
	}
	addr := net.JoinHostPort(hostname, port)
	proxyURL, err := t.proxyURLForRequest(req)
	if err != nil {
		return nil, err
	}
	dialer, err := buildUtlsContextDialerOrDirect(proxyURL)
	if err != nil {
		return nil, err
	}
	conn, err := dialChromeUTLSWithDialerNextProtos(req.Context(), dialer, "tcp", addr, hostname, t.helloID, []string{"http/1.1"})
	if err != nil {
		return nil, err
	}

	outReq := cloneRequestForHTTP1(req)
	if errWrite := runConnOperationWithContext(req.Context(), conn, func() error {
		return outReq.Write(conn)
	}); errWrite != nil {
		conn.Close()
		return nil, errWrite
	}
	resp, errRead := readHTTPResponse(req.Context(), conn, outReq)
	if errRead != nil {
		conn.Close()
		return nil, errRead
	}
	resp.Body = newConnBoundReadCloser(req.Context(), resp.Body, conn)
	return resp, nil
}

func (t *codexNativeTLSHTTP1RoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, fmt.Errorf("codex native tls http1: request is nil")
	}
	hostname := req.URL.Hostname()
	port := req.URL.Port()
	if port == "" {
		port = "443"
	}
	addr := net.JoinHostPort(hostname, port)
	proxyURL, err := t.proxyURLForRequest(req)
	if err != nil {
		return nil, err
	}
	dialer, err := buildUtlsContextDialerOrDirect(proxyURL)
	if err != nil {
		return nil, err
	}
	conn, err := dialCodexNativeTLSWithDialer(req.Context(), dialer, "tcp", addr, hostname)
	if err != nil {
		return nil, err
	}

	outReq := cloneRequestForHTTP1(req)
	if errWrite := runConnOperationWithContext(req.Context(), conn, func() error {
		return writeCodexNativeTLSHTTP1Request(outReq, conn)
	}); errWrite != nil {
		conn.Close()
		return nil, errWrite
	}
	resp, errRead := readHTTPResponse(req.Context(), conn, outReq)
	if errRead != nil {
		conn.Close()
		return nil, errRead
	}
	resp.Body = newConnBoundReadCloser(req.Context(), resp.Body, conn)
	return resp, nil
}

func (t *utlsHTTP1RoundTripper) proxyURLForRequest(req *http.Request) (string, error) {
	if t == nil || req == nil {
		return "", nil
	}
	if t.explicitProxyURL != "" {
		return t.explicitProxyURL, nil
	}
	if !t.useEnvironmentProxy {
		return "", nil
	}
	proxyURL, err := environmentProxyFunc()(req)
	if err != nil {
		return "", err
	}
	if proxyURL == nil {
		return "", nil
	}
	return proxyURL.String(), nil
}

func (t *codexNativeTLSHTTP1RoundTripper) proxyURLForRequest(req *http.Request) (string, error) {
	if t == nil || req == nil {
		return "", nil
	}
	if t.explicitProxyURL != "" {
		return t.explicitProxyURL, nil
	}
	if !t.useEnvironmentProxy {
		return "", nil
	}
	proxyURL, err := environmentProxyFunc()(req)
	if err != nil {
		return "", err
	}
	if proxyURL == nil {
		return "", nil
	}
	return proxyURL.String(), nil
}

func cloneRequestForHTTP1(req *http.Request) *http.Request {
	cloned := req.Clone(req.Context())
	cloned.Header = req.Header.Clone()
	cloned.RequestURI = ""
	cloned.Proto = "HTTP/1.1"
	cloned.ProtoMajor = 1
	cloned.ProtoMinor = 1
	return cloned
}

func readAndCloseRequestBody(req *http.Request) ([]byte, error) {
	if req == nil || req.Body == nil || req.Body == http.NoBody {
		if req != nil {
			req.Body = http.NoBody
			req.ContentLength = 0
		}
		return nil, nil
	}
	body, err := io.ReadAll(req.Body)
	if errClose := req.Body.Close(); err == nil {
		err = errClose
	}
	if err != nil {
		return nil, err
	}
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	return body, nil
}
