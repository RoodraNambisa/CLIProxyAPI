package management

import (
	"sync"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func newBindingPool(t *testing.T) *proxypool.Manager {
	t.Helper()
	pool, err := proxypool.NewManager("", &config.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Stop)
	return pool
}

func TestProxyPoolRejectedConfigDoesNotReplaceCredentialBinding(t *testing.T) {
	before, replacement := newBindingPool(t), newBindingPool(t)
	cfg := &config.Config{}
	cfg.ProxyPools = []config.ProxyPoolConfig{{}}
	h := &Handler{settings: configurationStore{draft: cfg}, proxyPoolManager: before}
	defer func() { _ = h.Shutdown(t.Context()) }()
	original := h.credentialView()
	h.SetProxyPoolManager(replacement)
	current := h.credentialView()
	if current.proxies != before || original.binding != current.binding || original.binding.lifetime.Err() != nil {
		t.Fatal("failed configuration invalidated the current runtime")
	}
}

func TestProxyPoolReplacementFollowsReload(t *testing.T) {
	h := &Handler{}
	defer func() { _ = h.Shutdown(t.Context()) }()
	next := newBindingPool(t)
	for i := 0; i < 16; i++ {
		h.SetProxyPoolManager(nil)
		cfg := &config.Config{}
		cfg.ProxyURL = "http://proxy.example.invalid"
		if i%2 == 0 {
			cfg.ProxyURL = "http://alternate.example.invalid"
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() { <-start; h.SetProxyPoolManager(next) })
		wg.Go(func() {
			<-start
			if err := h.SetConfig(cfg); err != nil {
				t.Error(err)
			}
		})
		close(start)
		wg.Wait()
		view := h.credentialView()
		observed, err := view.proxies.PreviewProxy(&coreauth.Auth{ID: "sample", Provider: "test"})
		if err != nil || view.proxies != next || observed.URL != cfg.ProxyURL {
			t.Fatal("published proxies use a different configuration than the handler")
		}
	}
}
