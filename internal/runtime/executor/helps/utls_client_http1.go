package helps

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func writeCodexNativeTLSHTTP1Request(req *http.Request, w io.Writer) error {
	if req == nil {
		return fmt.Errorf("codex native tls http1: request is nil")
	}
	if req.Body == nil || req.Body == http.NoBody {
		req.Body = http.NoBody
		req.ContentLength = 0
		return writeOrderedHTTP1RequestStream(req, w, nil, 0, codexHTTP1HeaderOrder, true)
	}
	if req.ContentLength > 0 {
		body := req.Body
		errWrite := writeOrderedHTTP1RequestStream(req, w, body, req.ContentLength, codexHTTP1HeaderOrder, true)
		errClose := body.Close()
		req.Body = http.NoBody
		if errWrite != nil {
			return errWrite
		}
		return errClose
	}

	body, err := readAndCloseRequestBody(req)
	if err != nil {
		return err
	}
	errWrite := writeOrderedHTTP1Request(req, w, body, codexHTTP1HeaderOrder, true)
	errClose := req.Body.Close()
	req.Body = http.NoBody
	if errWrite != nil {
		return errWrite
	}
	return errClose
}

func writeOrderedHTTP1Request(req *http.Request, w io.Writer, body []byte, order []orderedHeaderSpec, includeBody bool) error {
	bodyLength := req.ContentLength
	var reader io.Reader
	if body != nil {
		bodyLength = int64(len(body))
		reader = bytes.NewReader(body)
	}
	return writeOrderedHTTP1RequestStream(req, w, reader, bodyLength, order, includeBody)
}

func writeOrderedHTTP1RequestStream(req *http.Request, w io.Writer, body io.Reader, bodyLength int64, order []orderedHeaderSpec, includeBody bool) error {
	if req == nil || req.URL == nil {
		return fmt.Errorf("ordered http1: request is nil")
	}
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	if _, err := fmt.Fprintf(w, "%s %s HTTP/1.1\r\n", method, req.URL.RequestURI()); err != nil {
		return err
	}

	written := make(map[string]bool, len(order))
	for _, spec := range order {
		values, ok := orderedHeaderValues(req, bodyLength, spec)
		if !ok {
			continue
		}
		for _, value := range values {
			if err := writeHeaderLine(w, spec.wireName, value); err != nil {
				return err
			}
		}
		for _, key := range spec.keys {
			written[strings.ToLower(key)] = true
		}
		written[strings.ToLower(spec.wireName)] = true
	}

	for _, key := range sortedRemainingHeaderKeys(req.Header, written) {
		if skipOrderedHTTP1RemainderHeader(key) {
			continue
		}
		for _, value := range req.Header.Values(key) {
			if strings.TrimSpace(value) == "" {
				continue
			}
			if err := writeHeaderLine(w, key, value); err != nil {
				return err
			}
		}
	}

	if _, err := io.WriteString(w, "\r\n"); err != nil {
		return err
	}
	if includeBody && body != nil && bodyLength > 0 {
		_, err := io.CopyN(w, body, bodyLength)
		return err
	}
	return nil
}

func orderedHeaderValues(req *http.Request, bodyLength int64, spec orderedHeaderSpec) ([]string, bool) {
	switch strings.ToLower(spec.wireName) {
	case "host":
		host := req.Host
		if strings.TrimSpace(host) == "" && req.URL != nil {
			host = req.URL.Host
		}
		if strings.TrimSpace(host) == "" {
			return nil, false
		}
		return []string{host}, true
	case "content-length":
		if bodyLength < 0 {
			return nil, false
		}
		return []string{fmt.Sprintf("%d", bodyLength)}, true
	default:
		values := headerValuesForOrderedKeys(req.Header, spec.keys)
		if len(values) == 0 {
			return nil, false
		}
		return values, true
	}
}

func headerValuesForOrderedKeys(headers http.Header, keys []string) []string {
	for _, wanted := range keys {
		for key, values := range headers {
			if !strings.EqualFold(key, wanted) {
				continue
			}
			out := make([]string, 0, len(values))
			for _, value := range values {
				if strings.TrimSpace(value) != "" {
					out = append(out, value)
				}
			}
			return out
		}
	}
	return nil
}

func sortedRemainingHeaderKeys(headers http.Header, written map[string]bool) []string {
	keys := make([]string, 0, len(headers))
	for key := range headers {
		if written[strings.ToLower(key)] {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func skipOrderedHTTP1RemainderHeader(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade":
		return true
	default:
		return false
	}
}

func writeHeaderLine(w io.Writer, key string, value string) error {
	key = strings.TrimSpace(key)
	value = sanitizeHeaderValue(value)
	if key == "" || value == "" {
		return nil
	}
	_, err := fmt.Fprintf(w, "%s: %s\r\n", key, value)
	return err
}

func sanitizeHeaderValue(value string) string {
	value = strings.ReplaceAll(value, "\r", " ")
	value = strings.ReplaceAll(value, "\n", " ")
	return strings.TrimSpace(value)
}

func readHTTPResponse(ctx context.Context, conn net.Conn, req *http.Request) (*http.Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	type readResult struct {
		resp *http.Response
		err  error
	}
	resultCh := make(chan readResult, 1)
	go func() {
		resp, errRead := http.ReadResponse(bufio.NewReader(conn), req)
		resultCh <- readResult{resp: resp, err: errRead}
	}()
	select {
	case <-ctx.Done():
		conn.Close()
		return nil, ctx.Err()
	case result := <-resultCh:
		return result.resp, result.err
	}
}

type connBoundReadCloser struct {
	ctx    context.Context
	body   io.ReadCloser
	conn   net.Conn
	done   chan struct{}
	once   sync.Once
	cancel sync.Once
}

func newConnBoundReadCloser(ctx context.Context, body io.ReadCloser, conn net.Conn) io.ReadCloser {
	if body == nil {
		body = http.NoBody
	}
	wrapped := &connBoundReadCloser{
		ctx:  ctx,
		body: body,
		conn: conn,
		done: make(chan struct{}),
	}
	if ctx != nil && ctx.Done() != nil {
		go wrapped.closeConnOnContextDone()
	}
	return wrapped
}

func (c *connBoundReadCloser) Read(p []byte) (int, error) {
	return c.body.Read(p)
}

func (c *connBoundReadCloser) Close() error {
	var err error
	c.once.Do(func() {
		close(c.done)
		// These HTTP/1 connections are never reused. Interrupt the socket
		// before closing the parsed response, whose Close may otherwise
		// drain an unfinished body even after the caller stops reading.
		c.cancel.Do(func() { err = c.conn.Close() })
		if errClose := c.body.Close(); err == nil && !errors.Is(errClose, net.ErrClosed) && !errors.Is(errClose, io.ErrClosedPipe) {
			err = errClose
		}
	})
	return err
}

func (c *connBoundReadCloser) closeConnOnContextDone() {
	select {
	case <-c.ctx.Done():
		c.cancel.Do(func() {
			c.conn.Close()
		})
	case <-c.done:
	}
}

func utlsConnectionCacheKey(addr, proxyURL string) string {
	return addr + "|" + proxyURL
}

func (t *utlsRoundTripper) proxyURLForRequest(req *http.Request) (string, error) {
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

func stripHTTP2ConnectionHeaders(req *http.Request) *http.Request {
	if req == nil || req.Header == nil {
		return req
	}
	cloned := req.Clone(req.Context())
	cloned.Header = req.Header.Clone()
	for _, token := range strings.Split(cloned.Header.Get("Connection"), ",") {
		if token = strings.TrimSpace(token); token != "" {
			cloned.Header.Del(token)
		}
	}
	for _, key := range []string{"Connection", "Keep-Alive", "Proxy-Connection", "Transfer-Encoding", "Upgrade"} {
		cloned.Header.Del(key)
	}
	return cloned
}

// anthropicHosts contains the hosts that should use utls Chrome TLS fingerprint.
var anthropicHosts = map[string]struct{}{
	"api.anthropic.com": {},
}

// fallbackRoundTripper uses uTLS for selected HTTPS requests and falls back to
// the standard transport for all other requests.
type fallbackRoundTripper struct {
	handshakeTimeout time.Duration
	utls             http.RoundTripper
	fallback         http.RoundTripper
	allHTTPS         bool
}

func (f *fallbackRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme == "https" {
		if _, ok := anthropicHosts[strings.ToLower(req.URL.Hostname())]; f.allHTTPS || ok {
			if f.handshakeTimeout > 0 {
				req = req.WithContext(WithTLSHandshakeTimeout(req.Context(), f.handshakeTimeout))
			}
			return f.utls.RoundTrip(req)
		}
	}
	return f.fallback.RoundTrip(req)
}

// NewUtlsHTTPClient creates an HTTP client using utls Chrome TLS fingerprint.
// Use this for Claude API requests to match real Claude Code's TLS behavior.
// Falls back to standard transport for non-HTTPS requests.
func NewUtlsHTTPClient(cfg *config.Config, auth *cliproxyauth.Auth, timeout time.Duration) *http.Client {
	proxyURL := explicitProxyURL(cfg, auth)
	utlsRT := apiTransport(auth, proxyURL, claudeHTTP2)
	if utlsRT == nil {
		utlsRT = newUtlsRoundTripper(proxyURL, "", proxyURL == "" && environmentProxyConfigured())
	}
	standardTransport := proxyAwareFallbackTransport(nil, cfg, auth)

	client := &http.Client{
		Transport: &fallbackRoundTripper{
			handshakeTimeout: cfg.TLSHandshakeTimeout(),
			utls:             utlsRT,
			fallback:         standardTransport,
		},
	}
	if timeout > 0 {
		client.Timeout = timeout
	}
	return client
}
