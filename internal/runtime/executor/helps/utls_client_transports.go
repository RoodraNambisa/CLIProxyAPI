package helps

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	tls "github.com/refraction-networking/utls"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

// NewChromeUtlsHTTPClient creates an HTTP client that uses a Chrome-like uTLS
// ClientHello for all HTTPS requests and falls back to the normal proxy-aware
// transport for non-HTTPS URLs.
func NewChromeUtlsHTTPClient(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, timeout time.Duration, profile string) *http.Client {
	proxyURL := explicitProxyURL(cfg, auth)
	if proxyURL == "" {
		if transport := roundTripperFromContext(ctx); transport != nil {
			return newProxyHTTPClient(transport, timeout)
		}
	}
	client := &http.Client{
		Transport: &fallbackRoundTripper{
			handshakeTimeout: cfg.TLSHandshakeTimeout(),
			utls:             newUtlsRoundTripper(proxyURL, profile, proxyURL == "" && environmentProxyConfigured()),
			fallback:         proxyAwareFallbackTransport(ctx, cfg, auth),
			allHTTPS:         true,
		},
	}
	if timeout > 0 {
		client.Timeout = timeout
	}
	return client
}

// NewChromeUtlsHTTP1Client creates an HTTP client that uses a Chrome-like uTLS
// ClientHello for all HTTPS requests while forcing HTTP/1.1 framing.
func NewChromeUtlsHTTP1Client(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, timeout time.Duration, profile string) *http.Client {
	proxyURL := explicitProxyURL(cfg, auth)
	if proxyURL == "" {
		if transport := roundTripperFromContext(ctx); transport != nil {
			return newProxyHTTPClient(transport, timeout)
		}
	}
	client := &http.Client{
		Transport: &fallbackRoundTripper{
			handshakeTimeout: cfg.TLSHandshakeTimeout(),
			utls:             newUtlsHTTP1RoundTripper(proxyURL, profile, proxyURL == "" && environmentProxyConfigured()),
			fallback:         proxyAwareFallbackTransport(ctx, cfg, auth),
			allHTTPS:         true,
		},
	}
	if timeout > 0 {
		client.Timeout = timeout
	}
	return client
}

// NewCodexNativeTLSHTTP1Client creates an HTTP client that uses the native
// Codex TLS 1.2 fingerprint and writes HTTP/1.1 headers in Codex order.
func NewCodexNativeTLSHTTP1Client(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, timeout time.Duration) *http.Client {
	proxyURL := explicitProxyURL(cfg, auth)
	if proxyURL == "" {
		if transport := roundTripperFromContext(ctx); transport != nil {
			return newProxyHTTPClient(transport, timeout)
		}
	}
	client := &http.Client{
		Transport: &fallbackRoundTripper{
			handshakeTimeout: cfg.TLSHandshakeTimeout(),
			utls:             newCodexNativeTLSHTTP1RoundTripper(proxyURL, proxyURL == "" && environmentProxyConfigured()),
			fallback:         proxyAwareFallbackTransport(ctx, cfg, auth),
			allHTTPS:         true,
		},
	}
	if timeout > 0 {
		client.Timeout = timeout
	}
	return client
}

func explicitProxyURL(cfg *config.Config, auth *cliproxyauth.Auth) string {
	var proxyURL string
	if auth != nil {
		proxyURL = auth.EffectiveProxyURL()
	}
	if proxyURL == "" && cfg != nil {
		proxyURL = strings.TrimSpace(cfg.ProxyURL)
	}
	return proxyURL
}

func proxyAwareFallbackTransport(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth) http.RoundTripper {
	client := NewProxyAwareHTTPClient(ctx, cfg, auth, 0)
	if client != nil && client.Transport != nil {
		return client.Transport
	}
	return http.DefaultTransport
}

func chromeHelloID(profile string) tls.ClientHelloID {
	switch strings.ToLower(strings.TrimSpace(profile)) {
	case "chrome_120":
		return tls.HelloChrome_120
	case "chrome_120_pq":
		return tls.HelloChrome_120_PQ
	case "chrome_131":
		return tls.HelloChrome_131
	case "chrome_133":
		return tls.HelloChrome_133
	default:
		return tls.HelloChrome_Auto
	}
}

// DialChromeUTLSContext dials addr through the optional proxy URL and completes
// a Chrome-like uTLS handshake. It is used by transports that manage HTTP
// framing themselves, such as WebSocket handshakes.
func DialChromeUTLSContext(ctx context.Context, network, addr, serverName, proxyURL, profile string) (net.Conn, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" && environmentProxyConfigured() {
		envProxyURL, errEnvProxy := environmentProxyURLForHTTPSAddr(addr)
		if errEnvProxy != nil {
			return nil, errEnvProxy
		}
		proxyURL = envProxyURL
	}
	dialer, errBuild := buildUtlsContextDialerOrDirect(proxyURL)
	if errBuild != nil {
		return nil, errBuild
	}
	return dialChromeUTLSWithDialer(ctx, dialer, network, addr, serverName, chromeHelloID(profile))
}

// DialCodexNativeTLSContext dials addr through the optional proxy URL and
// completes a Codex-native TLS 1.2 handshake without ALPN.
func DialCodexNativeTLSContext(ctx context.Context, network, addr, serverName, proxyURL string) (net.Conn, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" && environmentProxyConfigured() {
		envProxyURL, errEnvProxy := environmentProxyURLForHTTPSAddr(addr)
		if errEnvProxy != nil {
			return nil, errEnvProxy
		}
		proxyURL = envProxyURL
	}
	dialer, errBuild := buildUtlsContextDialerOrDirect(proxyURL)
	if errBuild != nil {
		return nil, errBuild
	}
	return dialCodexNativeTLSWithDialer(ctx, dialer, network, addr, serverName)
}

// WrapCodexWebsocketHeaderOrder rewrites the initial HTTP/1.1 websocket
// handshake headers into the observed Codex order.
func WrapCodexWebsocketHeaderOrder(conn net.Conn) net.Conn {
	if conn == nil {
		return nil
	}
	return &orderedWebsocketHandshakeConn{Conn: conn}
}

// DialChromeUTLS is kept for call sites that do not have a request context.
func DialChromeUTLS(network, addr, serverName, proxyURL, profile string) (net.Conn, error) {
	return DialChromeUTLSContext(context.Background(), network, addr, serverName, proxyURL, profile)
}

type orderedWebsocketHandshakeConn struct {
	net.Conn
	mu        sync.Mutex
	buffer    bytes.Buffer
	rewritten bool
}

func (c *orderedWebsocketHandshakeConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rewritten {
		n, err := c.Conn.Write(p)
		return n, err
	}
	c.buffer.Write(p)
	buffered := c.buffer.Bytes()
	headerEnd := bytes.Index(buffered, []byte("\r\n\r\n"))
	if headerEnd < 0 {
		return len(p), nil
	}

	rawHeader := append([]byte(nil), buffered[:headerEnd+4]...)
	rest := append([]byte(nil), buffered[headerEnd+4:]...)
	rewritten, err := reorderHTTP1HeaderBlock(rawHeader, codexWebsocketHeaderOrder)
	if err != nil {
		return 0, err
	}
	payload := append(rewritten, rest...)
	if _, errWrite := c.Conn.Write(payload); errWrite != nil {
		return 0, errWrite
	}
	c.rewritten = true
	c.buffer.Reset()
	return len(p), nil
}

type parsedHeaderLine struct {
	name  string
	value string
}

func reorderHTTP1HeaderBlock(raw []byte, order []orderedHeaderSpec) ([]byte, error) {
	raw = bytes.TrimSuffix(raw, []byte("\r\n\r\n"))
	lines := bytes.Split(raw, []byte("\r\n"))
	if len(lines) == 0 || len(lines[0]) == 0 {
		return nil, fmt.Errorf("ordered websocket: empty request header")
	}

	headerLines := make([]parsedHeaderLine, 0, len(lines)-1)
	for _, line := range lines[1:] {
		if len(line) == 0 {
			continue
		}
		idx := bytes.IndexByte(line, ':')
		if idx <= 0 {
			return nil, fmt.Errorf("ordered websocket: malformed header line")
		}
		headerLines = append(headerLines, parsedHeaderLine{
			name:  string(line[:idx]),
			value: sanitizeHeaderValue(string(line[idx+1:])),
		})
	}

	var out bytes.Buffer
	out.Write(lines[0])
	out.WriteString("\r\n")
	written := make([]bool, len(headerLines))
	for _, spec := range order {
		for i, line := range headerLines {
			if written[i] || !orderedSpecMatchesHeader(spec, line.name) {
				continue
			}
			if err := writeHeaderLine(&out, spec.wireName, line.value); err != nil {
				return nil, err
			}
			written[i] = true
		}
	}
	for i, line := range headerLines {
		if written[i] {
			continue
		}
		if err := writeHeaderLine(&out, line.name, line.value); err != nil {
			return nil, err
		}
	}
	out.WriteString("\r\n")
	return out.Bytes(), nil
}

func orderedSpecMatchesHeader(spec orderedHeaderSpec, name string) bool {
	if strings.EqualFold(spec.wireName, name) {
		return true
	}
	for _, key := range spec.keys {
		if strings.EqualFold(key, name) {
			return true
		}
	}
	return false
}

type utlsContextDialer interface {
	DialContext(ctx context.Context, network, addr string) (net.Conn, error)
}

type directContextDialer struct {
	dialer net.Dialer
}

func (d directContextDialer) Dial(network, addr string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, addr)
}

func (d directContextDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return d.dialer.DialContext(ctx, network, addr)
}

type handshakeTimeoutKey struct{}

// WithTLSHandshakeTimeout carries the duration through proxy dialing without
// imposing a deadline on the dial, the request or its response stream.
func WithTLSHandshakeTimeout(ctx context.Context, timeout time.Duration) context.Context {
	if timeout <= 0 {
		return ctx
	}
	return context.WithValue(ctx, handshakeTimeoutKey{}, timeout)
}

func completeTLSHandshake(ctx context.Context, conn *tls.UConn) error {
	if budget, _ := ctx.Value(handshakeTimeoutKey{}).(time.Duration); budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	return conn.HandshakeContext(ctx)
}

func dialChromeUTLSWithDialer(ctx context.Context, dialer utlsContextDialer, network, addr, serverName string, helloID tls.ClientHelloID) (net.Conn, error) {
	return dialChromeUTLSWithDialerNextProtos(ctx, dialer, network, addr, serverName, helloID, nil)
}

func dialCodexNativeTLSWithDialer(ctx context.Context, dialer utlsContextDialer, network, addr, serverName string) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if dialer == nil {
		dialer = directContextDialer{}
	}
	conn, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}

	tlsConn := tls.UClient(conn, &tls.Config{ServerName: serverName}, tls.HelloCustom)
	spec := codexNativeTLS12ClientHelloSpec()
	if errApply := tlsConn.ApplyPreset(&spec); errApply != nil {
		conn.Close()
		return nil, errApply
	}
	tlsConn.SetSNI(serverName)
	if errHandshake := completeTLSHandshake(ctx, tlsConn); errHandshake != nil {
		conn.Close()
		return nil, errHandshake
	}
	return tlsConn, nil
}

func dialChromeUTLSWithDialerNextProtos(ctx context.Context, dialer utlsContextDialer, network, addr, serverName string, helloID tls.ClientHelloID, nextProtos []string) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if dialer == nil {
		dialer = directContextDialer{}
	}
	conn, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}

	tlsConfig := &tls.Config{ServerName: serverName}
	clientHelloID := helloID
	if len(nextProtos) > 0 {
		tlsConfig.NextProtos = append([]string(nil), nextProtos...)
		clientHelloID = tls.HelloCustom
	}
	tlsConn := tls.UClient(conn, tlsConfig, clientHelloID)
	if len(nextProtos) > 0 {
		spec, errSpec := chromeSpecWithALPN(helloID, nextProtos)
		if errSpec != nil {
			conn.Close()
			return nil, errSpec
		}
		if errApply := tlsConn.ApplyPreset(&spec); errApply != nil {
			conn.Close()
			return nil, errApply
		}
	}
	if errHandshake := completeTLSHandshake(ctx, tlsConn); errHandshake != nil {
		conn.Close()
		return nil, errHandshake
	}
	return tlsConn, nil
}

func chromeSpecWithALPN(helloID tls.ClientHelloID, nextProtos []string) (tls.ClientHelloSpec, error) {
	spec, err := tls.UTLSIdToSpec(helloID)
	if err != nil {
		return tls.ClientHelloSpec{}, err
	}
	nextProtos = append([]string(nil), nextProtos...)
	extensions := make([]tls.TLSExtension, 0, len(spec.Extensions)+1)
	foundALPN := false
	for _, ext := range spec.Extensions {
		switch ext := ext.(type) {
		case *tls.ALPNExtension:
			foundALPN = true
			extensions = append(extensions, &tls.ALPNExtension{AlpnProtocols: nextProtos})
		case *tls.ApplicationSettingsExtension, *tls.ApplicationSettingsExtensionNew:
			continue
		default:
			extensions = append(extensions, ext)
		}
	}
	if !foundALPN {
		extensions = append(extensions, &tls.ALPNExtension{AlpnProtocols: nextProtos})
	}
	spec.Extensions = extensions
	return spec, nil
}

func codexNativeTLS12ClientHelloSpec() tls.ClientHelloSpec {
	return tls.ClientHelloSpec{
		TLSVersMin: tls.VersionTLS12,
		TLSVersMax: tls.VersionTLS12,
		CipherSuites: []uint16{
			tls.FAKE_TLS_EMPTY_RENEGOTIATION_INFO_SCSV,
			0xc02c, 0xc02b, 0xc024, 0xc023, 0xc00a, 0xc009, 0xc008,
			0xc030, 0xc02f, 0xc028, 0xc027, 0xc014, 0xc013, 0xc012,
			0x009d, 0x009c, 0x003d, 0x003c, 0x0035, 0x002f, 0x000a,
		},
		CompressionMethods: []uint8{0},
		Extensions: []tls.TLSExtension{
			&tls.SNIExtension{},
			&tls.SupportedCurvesExtension{Curves: []tls.CurveID{
				tls.CurveP256,
				tls.CurveP384,
				tls.CurveP521,
			}},
			&tls.SupportedPointsExtension{SupportedPoints: []uint8{0}},
			&tls.SignatureAlgorithmsExtension{SupportedSignatureAlgorithms: []tls.SignatureScheme{
				tls.SignatureScheme(0x0401),
				tls.SignatureScheme(0x0201),
				tls.SignatureScheme(0x0501),
				tls.SignatureScheme(0x0601),
				tls.SignatureScheme(0x0403),
				tls.SignatureScheme(0x0203),
				tls.SignatureScheme(0x0503),
				tls.SignatureScheme(0x0603),
			}},
			&tls.StatusRequestExtension{},
			&tls.SCTExtension{},
			&tls.ExtendedMasterSecretExtension{},
		},
	}
}

func buildUtlsContextDialerOrDirect(raw string) (utlsContextDialer, error) {
	dialer, mode, errBuild := proxyutil.BuildContextDialer(raw)
	if errBuild != nil {
		return nil, errBuild
	}
	if mode == proxyutil.ModeInherit || dialer == nil {
		return directContextDialer{}, nil
	}
	return dialer, nil
}

func environmentProxyURLForHTTPSAddr(addr string) (string, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "", nil
	}
	req := &http.Request{URL: &url.URL{Scheme: "https", Host: addr}}
	proxyURL, err := environmentProxyFunc()(req)
	if err != nil {
		return "", err
	}
	if proxyURL == nil {
		return "", nil
	}
	return proxyURL.String(), nil
}

func runConnOperationWithContext(ctx context.Context, conn net.Conn, op func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	resultCh := make(chan error, 1)
	go func() {
		resultCh <- op()
	}()
	select {
	case <-ctx.Done():
		conn.Close()
		return ctx.Err()
	case err := <-resultCh:
		return err
	}
}
