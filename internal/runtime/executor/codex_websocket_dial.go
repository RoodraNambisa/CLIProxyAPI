package executor

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	log "github.com/sirupsen/logrus"
)

func (e *CodexWebsocketsExecutor) dialCodexWebsocket(ctx context.Context, auth *cliproxyauth.Auth, wsURL string, headers http.Header) (*websocket.Conn, *http.Response, error) {
	if codexauth.IsAgentIdentityMetadata(authMetadata(auth)) {
		headers = headers.Clone()
		if headers == nil {
			headers = make(http.Header)
		}
		authorization, errAuthorization := codexauth.AuthorizationHeader(authMetadata(auth), "", time.Now())
		if errAuthorization != nil {
			return nil, nil, fmt.Errorf("codex websockets executor: build dial authorization: %w", errAuthorization)
		}
		headers.Set("Authorization", authorization)
	}
	dialer := newProxyAwareWebsocketDialer(ctx, e.cfg, auth)
	dialer.HandshakeTimeout = codexResponsesWebsocketHandshakeTO
	writeCompression := false
	if e.cfg != nil && e.cfg.Codex.WebsocketCompression != nil {
		writeCompression = *e.cfg.Codex.WebsocketCompression
		dialer.EnableCompression = writeCompression
	}
	if ctx == nil {
		ctx = context.Background()
	}
	headers, storeCookies, errCookies := helps.PrepareAutoCookieHandshake(ctx, e.cfg, auth, wsURL, headers)
	if errCookies != nil {
		return nil, nil, errCookies
	}
	conn, resp, err := dialer.DialContext(ctx, wsURL, headers)
	if err != nil && resp == nil {
		// No HTTP response exists. Record only an actual dial, never a
		// local policy or replay check rejected before DialContext.
		requestcapture.OpenSend(ctx, "WS", headers, []byte{}).Finish(err)
	}
	storeCookies(resp)
	if resp != nil {
		helps.ObserveCodexHTTPQuota(ctx, auth, resp.Header)
	}
	helps.ObserveUpstreamWebsocketDial(ctx, resp, err)
	if conn != nil {
		// Gorilla writes compressed frames only after successful negotiation.
		conn.EnableWriteCompression(writeCompression)
	}
	return conn, resp, err
}

// DialCodexLiveWebsocket keeps native realtime traffic outside Responses state.
// Browser credential-bearing subprotocols are never forwarded to the upstream.
func (e *CodexExecutor) DialCodexLiveWebsocket(ctx context.Context, auth *cliproxyauth.Auth, target string, headers http.Header, protocols []string) (*websocket.Conn, *http.Response, error) {
	if !cliproxyauth.SupportsCodexLive(auth) {
		return nil, nil, statusErr{code: http.StatusNotImplemented, msg: "Codex realtime requires standard OAuth", skipAuthResult: true}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if errCtx := ctx.Err(); errCtx != nil {
		return nil, nil, errCtx
	}
	ctx = contextWithCodexFingerprintPersona(ctx, e.cfg, auth)
	req, errRequest := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if errRequest != nil {
		return nil, nil, errRequest
	}
	req.Header = headers.Clone()
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	if errPrepare := e.PrepareRequest(req, auth); errPrepare != nil {
		return nil, nil, errPrepare
	}
	for key := range req.Header {
		if strings.EqualFold(key, "Sec-WebSocket-Protocol") {
			delete(req.Header, key)
		}
	}
	dialer := newProxyAwareWebsocketDialer(ctx, e.cfg, auth)
	for _, protocol := range protocols {
		if protocol == "realtime" {
			dialer.Subprotocols = []string{"realtime"}
			break
		}
	}
	cookieHeaders, storeCookies, errCookies := helps.PrepareAutoCookieHandshake(ctx, e.cfg, auth, target, req.Header)
	if errCookies != nil {
		return nil, nil, errCookies
	}
	conn, resp, errDial := helps.DialWebsocketHandshake(ctx, dialer, target, cookieHeaders)
	storeCookies(resp)
	helps.ObserveUpstreamWebsocketDial(ctx, resp, errDial)
	if conn != nil {
		conn.EnableWriteCompression(false)
	}
	return conn, resp, errDial
}

func newProxyAwareWebsocketDialer(ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth) *websocket.Dialer {
	dialer := &websocket.Dialer{
		Proxy:             http.ProxyFromEnvironment,
		HandshakeTimeout:  codexResponsesWebsocketHandshakeTO,
		EnableCompression: true,
		NetDialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
	}

	proxyURL := effectiveWebsocketProxyURL(cfg, auth)
	if proxyURL == "" {
		return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, proxyURL)
	}

	setting, errParse := proxyutil.Parse(proxyURL)
	if errParse != nil {
		log.Errorf("codex websockets executor: %v", errParse)
		dialer.Proxy = nil
		dialer.NetDialContext = func(context.Context, string, string) (net.Conn, error) {
			return nil, errParse
		}
		return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, proxyURL)
	}

	switch setting.Mode {
	case proxyutil.ModeDirect:
		dialer.Proxy = nil
		return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, proxyURL)
	case proxyutil.ModeProxy:
	default:
		return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, "")
	}

	proxyDialer, _, errBuild := proxyutil.BuildContextDialer(proxyURL)
	if errBuild != nil {
		log.Errorf("codex websockets executor: configure proxy dialer failed: %v", errBuild)
		dialer.Proxy = nil
		dialer.NetDialContext = func(context.Context, string, string) (net.Conn, error) {
			return nil, errBuild
		}
		return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, proxyURL)
	}
	dialer.Proxy = nil
	dialer.NetDialContext = proxyDialer.DialContext

	return enableCodexWebsocketUTLS(dialer, ctx, cfg, auth, proxyURL)
}

func effectiveWebsocketProxyURL(cfg *config.Config, auth *cliproxyauth.Auth) string {
	if auth != nil {
		if proxyURL := strings.TrimSpace(auth.EffectiveProxyURL()); proxyURL != "" {
			return proxyURL
		}
	}
	if cfg != nil {
		return strings.TrimSpace(cfg.ProxyURL)
	}
	return ""
}

func websocketProxyIdentity(cfg *config.Config, auth *cliproxyauth.Auth) string {
	proxyURL := effectiveWebsocketProxyURL(cfg, auth)
	if proxyURL == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(proxyURL))
	return fmt.Sprintf("%x", sum[:])
}

func enableCodexWebsocketUTLS(dialer *websocket.Dialer, ctx context.Context, cfg *config.Config, auth *cliproxyauth.Auth, proxyURL string) *websocket.Dialer {
	if dialer == nil || !codexFingerprintJA3Enabled(cfg) {
		return dialer
	}
	dialer.Proxy = nil
	dialer.NetDialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		serverName := addr
		if host, _, errSplit := net.SplitHostPort(addr); errSplit == nil && strings.TrimSpace(host) != "" {
			serverName = host
		}
		ctx = helps.WithTLSHandshakeTimeout(ctx, cfg.TLSHandshakeTimeout())
		conn, err := helps.DialCodexNativeTLSContext(ctx, network, addr, serverName, proxyURL)
		if err != nil {
			return nil, err
		}
		return helps.WrapCodexWebsocketHeaderOrder(conn), nil
	}
	return dialer
}

func buildCodexResponsesWebsocketURL(httpURL string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(httpURL))
	if err != nil {
		return "", err
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http":
		parsed.Scheme = "ws"
	case "https":
		parsed.Scheme = "wss"
	default:
		return "", fmt.Errorf("codex websockets executor: unsupported responses websocket URL scheme %q", parsed.Scheme)
	}
	if strings.TrimSpace(parsed.Host) == "" {
		return "", fmt.Errorf("codex websockets executor: responses websocket URL host is empty")
	}
	return parsed.String(), nil
}
