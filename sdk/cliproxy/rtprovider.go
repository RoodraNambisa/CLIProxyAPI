package cliproxy

import (
	"net/http"
	"strings"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	log "github.com/sirupsen/logrus"
)

// The SDK and executors share the same standard HTTP binding for an
// installation. A standalone provider owns only its unregistered fallback.
type defaultRoundTripperProvider struct {
	fallback       proxyutil.TransportPool
	buildTransport func(string) (*http.Transport, proxyutil.Mode, error)
}

func newDefaultRoundTripperProvider() *defaultRoundTripperProvider {
	return &defaultRoundTripperProvider{buildTransport: proxyutil.BuildHTTPTransport}
}

func (p *defaultRoundTripperProvider) RoundTripperFor(a *coreauth.Auth) http.RoundTripper {
	if a == nil || a.RuntimeInstanceRetired() {
		return nil
	}
	raw := a.EffectiveProxyURL()
	if raw == "" {
		return nil
	}
	pool := a.TransportPool()
	if pool == nil {
		pool = &p.fallback
	}
	key, signature := a.ProxyTransportKey("proxy", raw)
	return pool.Acquire(key, signature, func() proxyutil.IdleTransport {
		build := p.buildTransport
		if build == nil {
			build = proxyutil.BuildHTTPTransport
		}
		tr, _, err := build(raw)
		if err != nil {
			log.Warn("unable to build proxy transport")
			return nil
		}
		if tr == nil {
			return nil
		}
		return tr
	})
}

func (p *defaultRoundTripperProvider) EvictAuth(id string) {
	if p != nil {
		p.fallback.EvictAuth(strings.TrimSpace(id))
	}
}

func (p *defaultRoundTripperProvider) CloseIdleConnections() {
	if p != nil {
		p.fallback.Reset()
	}
}
