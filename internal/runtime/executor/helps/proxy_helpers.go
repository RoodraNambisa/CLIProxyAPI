package helps

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	log "github.com/sirupsen/logrus"
	"golang.org/x/net/http/httpproxy"
)

var (
	environmentProxyKeys   = []string{"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"}
	environmentNoProxyKeys = []string{"NO_PROXY", "no_proxy"}
	serverTransport        atomic.Pointer[http.Transport]
)

// EnableServerTransportPools opts the standalone binary into larger idle
// pools. An embedding application may use RegisterProtocol on its default
// transport; cloning it would silently discard those protocol handlers.
func EnableServerTransportPools() {
	base, _ := http.DefaultTransport.(*http.Transport)
	serverTransport.Store(base)
}

type proxyConfigurationError struct {
	proxy string
}

func (e *proxyConfigurationError) Error() string {
	if e == nil || strings.TrimSpace(e.proxy) == "" {
		return "proxy configuration is unavailable"
	}
	return "proxy configuration is unavailable: " + e.proxy
}

func (*proxyConfigurationError) StatusCode() int                { return http.StatusServiceUnavailable }
func (*proxyConfigurationError) SkipAuthResult() bool           { return true }
func (*proxyConfigurationError) RetryOtherAuth() bool           { return true }
func (*proxyConfigurationError) ProxyInfrastructureError() bool { return true }

type proxyConfigurationErrorTransport struct {
	err error
}

func (t proxyConfigurationErrorTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, t.err
}

// NewProxyAwareHTTPClient creates an HTTP client with proper proxy configuration priority:
// 1. Use auth.ProxyURL if configured (highest priority)
// 2. Use cfg.ProxyURL if auth proxy is not configured
// 3. Use RoundTripper from context if no explicit proxy is configured
// 4. Use environment proxy settings if neither explicit nor injected transports are configured
//
// Parameters:
//   - ctx: The context containing optional RoundTripper
//   - cfg: The application configuration
//   - auth: The authentication information
//   - timeout: The client timeout (0 means no timeout)
//
// Returns:
//   - *http.Client: An HTTP client with configured proxy or transport
func NewProxyAwareHTTPClient(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, timeout time.Duration) *http.Client {
	contextTransport := roundTripperFromContext(ctx)

	var proxyURL string
	if auth != nil {
		proxyURL = auth.EffectiveProxyURL()
	}
	if proxyURL == "" && cfg != nil {
		proxyURL = strings.TrimSpace(cfg.ProxyURL)
	}

	if proxyURL != "" || contextTransport == nil {
		if tr := apiTransport(auth, proxyURL, standardHTTP); tr != nil {
			return newProxyHTTPClient(tr, timeout)
		}
	}
	if proxyURL != "" {
		if transport := explicitProxyTransport(auth, proxyURL, "proxy", buildProxyTransport); transport != nil {
			return newProxyHTTPClient(transport, timeout)
		}
		log.Errorf("failed to setup explicit proxy from URL: %s", proxyutil.MaskProxyURL(proxyURL))
		return newProxyConfigurationErrorClient(proxyURL, timeout)
	}

	if contextTransport != nil {
		return newProxyHTTPClient(contextTransport, timeout)
	}

	if environmentProxyConfigured() {
		return newProxyHTTPClient(newEnvironmentProxyTransport(poolFor(auth)), timeout)
	}

	// A host application can supply its own default RoundTripper. Keep
	// that contract, including tracing and authentication wrappers.
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil && base == serverTransport.Load() {
		return newProxyHTTPClient(sharedTransport(poolFor(auth), "direct", "", func() *http.Transport {
			direct := base.Clone()
			// The live environment was checked above. ProxyFromEnvironment
			// can otherwise retain a previous proxy after it was cleared.
			direct.Proxy = nil
			return sharedUpstreamTransport(base, direct)
		}), timeout)
	}
	return newProxyHTTPClient(nil, timeout)
}

// NewProxyAwareHTTP1Client creates an HTTP client with the same proxy priority
// as NewProxyAwareHTTPClient, but disables HTTP/2 on transports it controls.
func NewProxyAwareHTTP1Client(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, timeout time.Duration) *http.Client {
	return newProxyAwareHTTP1Client(ctx, cfg, auth, timeout, false)
}

// NewStrictHTTP1Client also constrains an injected *http.Transport. A custom
// RoundTripper retains control of its own protocol and lifetime.
func NewStrictHTTP1Client(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, timeout time.Duration) *http.Client {
	return newProxyAwareHTTP1Client(ctx, cfg, auth, timeout, true)
}

func newProxyAwareHTTP1Client(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, timeout time.Duration, forceInjectedHTTP1 bool) *http.Client {
	contextTransport := roundTripperFromContext(ctx)

	var proxyURL string
	if auth != nil {
		proxyURL = auth.EffectiveProxyURL()
	}
	if proxyURL == "" && cfg != nil {
		proxyURL = strings.TrimSpace(cfg.ProxyURL)
	}

	if proxyURL != "" || contextTransport == nil {
		if tr := apiTransport(auth, proxyURL, forceHTTP1); tr != nil {
			return newProxyHTTPClient(tr, timeout)
		}
	}
	if proxyURL != "" {
		if transport := explicitProxyTransport(auth, proxyURL, "proxy-h1", func(raw string) *http.Transport {
			if transport := buildProxyTransport(raw); transport != nil {
				return cloneTransportWithHTTP1(transport)
			}
			return nil
		}); transport != nil {
			return newProxyHTTPClient(transport, timeout)
		}
		log.Errorf("failed to setup explicit HTTP/1.1 proxy from URL: %s", proxyutil.MaskProxyURL(proxyURL))
		return newProxyConfigurationErrorClient(proxyURL, timeout)
	}

	if contextTransport != nil {
		if tr, ok := contextTransport.(*http.Transport); forceInjectedHTTP1 && ok && tr != nil {
			// A one-off clone has no owner to reclaim its idle connections.
			oneShot := cloneTransportWithHTTP1(tr)
			oneShot.DisableKeepAlives = true
			return newProxyHTTPClient(oneShot, timeout)
		}
		return newProxyHTTPClient(contextTransport, timeout)
	}

	if environmentProxyConfigured() {
		return newProxyHTTPClient(newEnvironmentProxyHTTP1Transport(poolFor(auth)), timeout)
	}
	return newProxyHTTPClient(sharedTransport(poolFor(auth), "direct-h1", "", NewDirectHTTP1Transport), timeout)
}

func roundTripperFromContext(ctx context.Context) http.RoundTripper {
	if ctx == nil {
		return nil
	}
	rt, ok := ctx.Value("cliproxy.roundtripper").(http.RoundTripper)
	if !ok || rt == nil {
		return nil
	}
	return rt
}

// Standalone executors have no manager lifecycle. Registered credentials
// always carry their manager's pool, even in a late request after shutdown.
var standaloneTransports proxyutil.TransportPool

func poolFor(a *cliproxyauth.Auth) *proxyutil.TransportPool {
	if pool := a.TransportPool(); pool != nil {
		return pool
	}
	return &standaloneTransports
}

func explicitProxyTransport(a *cliproxyauth.Auth, raw, protocol string, build func(string) *http.Transport) *http.Transport {
	if a != nil && a.RuntimeInstanceRetired() {
		tr := build(raw)
		if tr != nil {
			tr.DisableKeepAlives = true
		}
		return tr
	}
	key, signature := a.ProxyTransportKey(protocol, raw)
	tr, _ := poolFor(a).Acquire(key, signature, func() proxyutil.IdleTransport {
		built := build(raw)
		if built == nil {
			return nil
		}
		return built
	}).(*http.Transport)
	return tr
}

func sharedTransport(pool *proxyutil.TransportPool, protocol, signature string, build func() *http.Transport) *http.Transport {
	var digest [32]byte
	if signature != "" {
		digest = sha256.Sum256([]byte(signature))
	}
	tr, _ := pool.Acquire(proxyutil.TransportKey{Protocol: protocol}, digest, func() proxyutil.IdleTransport { return build() }).(*http.Transport)
	return tr
}

// CloseProxyTransportCachesForAuth affects standalone executors only.
func CloseProxyTransportCachesForAuth(authID string) {
	standaloneTransports.EvictAuth(strings.TrimSpace(authID))
}

// CloseUnscopedProxyTransportCaches resets pools used by standalone executors.
func CloseUnscopedProxyTransportCaches() { standaloneTransports.Reset() }

// CloseAllProxyTransportCaches clears standalone pools. Managers own their own cleanup.
func CloseAllProxyTransportCaches() { standaloneTransports.Reset() }

func newProxyHTTPClient(transport http.RoundTripper, timeout time.Duration) *http.Client {
	client := &http.Client{Transport: transport}
	if timeout > 0 {
		client.Timeout = timeout
	}
	return client
}

func newProxyConfigurationErrorClient(proxyURL string, timeout time.Duration) *http.Client {
	errProxy := &proxyConfigurationError{proxy: proxyutil.MaskProxyURL(proxyURL)}
	return newProxyHTTPClient(proxyConfigurationErrorTransport{err: errProxy}, timeout)
}

// buildProxyTransport creates an HTTP transport configured for the given proxy URL.
// It supports SOCKS5, HTTP, and HTTPS proxy protocols.
//
// Parameters:
//   - proxyURL: The proxy URL string (e.g., "socks5://user:pass@host:port", "http://host:port")
//
// Returns:
//   - *http.Transport: A configured transport, or nil if the proxy URL is invalid
func buildProxyTransport(proxyURL string) *http.Transport {
	transport, _, errBuild := proxyutil.BuildHTTPTransport(proxyURL)
	if errBuild != nil {
		log.Errorf("%v", errBuild)
		return nil
	}
	return transport
}

func environmentProxyConfigured() bool {
	for _, key := range environmentProxyKeys {
		if strings.TrimSpace(os.Getenv(key)) != "" {
			return true
		}
	}
	return false
}

func newEnvironmentProxyTransport(pool *proxyutil.TransportPool) *http.Transport {
	signature := environmentProxySignature()
	return sharedTransport(pool, "environment", signature, func() *http.Transport {
		proxyFunc := environmentProxyFunc()
		if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
			clone := base.Clone()
			clone.Proxy = proxyFunc
			return sharedUpstreamTransport(base, clone)
		}
		return &http.Transport{Proxy: proxyFunc}
	})
}

func newEnvironmentProxyHTTP1Transport(pool *proxyutil.TransportPool) *http.Transport {
	signature := environmentProxySignature()
	return sharedTransport(pool, "environment-h1", signature, func() *http.Transport {
		return cloneTransportWithHTTP1(newEnvironmentProxyTransport(pool))
	})
}

// Go's default of two idle HTTP/1 connections per host forces repeated
// dials during bursts of short generations. Raise the ceiling only on the
// shared pools; per-credential settings, active concurrency and deadlines
// stay independent. No connection is opened until an actual request.
func sharedUpstreamTransport(base, cloned *http.Transport) *http.Transport {
	if base == serverTransport.Load() && cloned != nil && cloned.MaxIdleConnsPerHost == 0 && cloned.MaxIdleConns == 100 && !cloned.DisableKeepAlives {
		cloned.MaxIdleConns = 512
		cloned.MaxIdleConnsPerHost = 256
	}
	return cloned
}

// NewDirectHTTP1Transport constructs a provider-owned HTTP/1.1 fallback.
// Configured proxies and environment proxies are selected before this path.
func NewDirectHTTP1Transport() *http.Transport {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok || base == nil {
		base = &http.Transport{}
	}
	direct := cloneTransportWithHTTP1(base)
	if base == serverTransport.Load() {
		direct.Proxy = nil
	}
	return sharedUpstreamTransport(base, direct)
}

func cloneTransportWithHTTP1(base *http.Transport) *http.Transport {
	if base == nil {
		return nil
	}
	clone := base.Clone()
	clone.ForceAttemptHTTP2 = false
	clone.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
	if clone.TLSClientConfig == nil {
		clone.TLSClientConfig = &tls.Config{}
	} else {
		clone.TLSClientConfig = clone.TLSClientConfig.Clone()
	}
	clone.TLSClientConfig.NextProtos = []string{"http/1.1"}
	return clone
}

func environmentProxySignature() string {
	values := make([]string, 0, len(environmentProxyKeys)+len(environmentNoProxyKeys))
	for _, key := range environmentProxyKeys {
		values = append(values, key+"="+strings.TrimSpace(os.Getenv(key)))
	}
	for _, key := range environmentNoProxyKeys {
		values = append(values, key+"="+strings.TrimSpace(os.Getenv(key)))
	}
	return strings.Join(values, "|")
}

func environmentProxyFunc() func(*http.Request) (*url.URL, error) {
	cfg := httpproxy.FromEnvironment()
	proxyFunc := cfg.ProxyFunc()
	return func(req *http.Request) (*url.URL, error) {
		if req == nil || req.URL == nil {
			return nil, nil
		}
		return proxyFunc(req.URL)
	}
}

// ResolvedRequestProxy pins environment proxy selection to the business target.
// Metadata clients must not re-evaluate NO_PROXY for the lookup service host.
func ResolvedRequestProxy(cfg *config.Config, auth *cliproxyauth.Auth, target string) string {
	raw := ""
	if auth != nil {
		raw = auth.EffectiveProxyURL()
	}
	if raw == "" && cfg != nil {
		raw = cfg.ProxyURL
	}
	setting, err := proxyutil.Parse(raw)
	if err != nil {
		return ""
	}
	if setting.Mode == proxyutil.ModeDirect {
		return "direct"
	}
	if setting.Mode == proxyutil.ModeProxy {
		return raw
	}
	target = strings.Replace(strings.Replace(target, "wss://", "https://", 1), "ws://", "http://", 1)
	req, err := http.NewRequest(http.MethodGet, target, nil)
	if err != nil {
		return ""
	}
	proxy, err := environmentProxyFunc()(req)
	if err != nil || proxy == nil {
		return "direct"
	}
	return proxy.String()
}
