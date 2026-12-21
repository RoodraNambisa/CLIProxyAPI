package access

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
)

func configForClient(key string) *config.Config {
	return &config.Config{SDKConfig: config.SDKConfig{APIKeys: []string{key}}}
}

func TestConfigKeysDoNotEnterExtensionRegistry(t *testing.T) {
	manager := sdkaccess.NewManager()
	before := len(sdkaccess.RegisteredProviders())
	if _, err := ApplyAccessProviders(manager, nil, configForClient("isolated-client")); err != nil {
		t.Fatal(err)
	}
	if len(sdkaccess.RegisteredProviders()) != before {
		t.Fatal("a service's configured keys became available to the process-wide extension registry")
	}
}

func TestParallelManagersKeepTheirOwnRequestKeys(t *testing.T) {
	const services = 8
	var group sync.WaitGroup
	start := make(chan struct{})
	for id := range services {
		group.Go(func() {
			manager := sdkaccess.NewManager()
			key := "client-" + string(rune('a'+id))
			other := "client-" + string(rune('a'+(id+1)%services))
			cfg := configForClient(key)
			r := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			<-start
			for range 80 {
				if _, err := ApplyAccessProviders(manager, nil, cfg); err != nil {
					t.Error(err)
					return
				}
				r.Header.Set("Authorization", "Bearer "+key)
				if result, err := manager.Authenticate(t.Context(), r); err != nil || result == nil || result.Principal != key {
					t.Errorf("service %d lost its configured client", id)
					return
				}
				r.Header.Set("Authorization", "Bearer "+other)
				if result, err := manager.Authenticate(t.Context(), r); err == nil || result != nil {
					t.Errorf("service %d accepted a foreign client", id)
					return
				}
			}
		})
	}
	close(start)
	group.Wait()
}

func BenchmarkRequestKeyAuthentication(b *testing.B) {
	manager := sdkaccess.NewManager()
	cfg := configForClient("sample-client")
	cfg.APIKeyGroups = []config.APIKeyGroup{{APIKey: "sample-client", Providers: []string{"codex", "gemini"}}}
	if _, err := ApplyAccessProviders(manager, nil, cfg); err != nil {
		b.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	r.Header.Set("Authorization", "Bearer sample-client")
	b.ReportAllocs()
	for b.Loop() {
		if res, err := manager.Authenticate(b.Context(), r); err != nil || res == nil {
			b.Fatal("expected configured client")
		}
	}
}
