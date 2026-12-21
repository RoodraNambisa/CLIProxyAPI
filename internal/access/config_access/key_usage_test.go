package configaccess

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func installKeys(m *sdkaccess.Manager, keys []string) *provider {
	next := ConfiguredProvider(&sdkconfig.SDKConfig{APIKeys: keys}, m.Providers())
	m.SetProviders(sdkaccess.ProvidersWithConfig(next))
	return configured(m.Providers())
}
func TestAPIKeyUsageAuthenticationAndLifecycle(t *testing.T) {
	m := sdkaccess.NewManager()
	keys := []string{"used-fixture", "unused-fixture"}
	p := installKeys(m, keys)
	request := httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	request.Header.Set("Authorization", "Bearer invalid-fixture")
	if _, err := m.Authenticate(t.Context(), request); err == nil || len(APIKeyLastUsed(m, keys)) != 0 {
		t.Fatal("failed authentication recorded key use")
	}
	request.Header.Set("Authorization", "Bearer used-fixture")
	if _, err := m.Authenticate(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	before := APIKeyLastUsed(m, keys)
	if len(before) != 1 || before[keys[0]] == "" {
		t.Fatal("successful authentication did not record only the accepted key")
	}
	if _, err := time.Parse(time.RFC3339Nano, before[keys[0]]); err != nil {
		t.Fatal(err)
	}
	next := installKeys(m, keys)
	if p.keys[keys[0]].used != next.keys[keys[0]].used || APIKeyLastUsed(m, keys)[keys[0]] != before[keys[0]] {
		t.Fatal("hot reload lost the last-use time")
	}
	other := sdkaccess.NewManager()
	installKeys(other, keys)
	if len(APIKeyLastUsed(other, keys)) != 0 {
		t.Fatal("another service inherited a key's last use")
	}
	installKeys(other, nil)
	if APIKeyLastUsed(m, keys)[keys[0]] != before[keys[0]] {
		t.Fatal("independent reload discarded usage")
	}
	installKeys(m, keys[1:])
	installKeys(m, keys)
	noteAPIKeyUse(p.keys[keys[0]].used, time.Now().Add(time.Hour))
	if len(APIKeyLastUsed(m, keys)) != 0 {
		t.Fatal("retired provider restored a deleted and re-added key's old use time")
	}
	if len(APIKeyLastUsed(nil, keys)) != 0 {
		t.Fatal("missing manager returned data")
	}
}

func TestAPIKeyUsageConcurrentUpdatesNeverMoveBackwards(t *testing.T) {
	m := sdkaccess.NewManager()
	keys := []string{"concurrent-fixture"}
	counter := installKeys(m, keys).keys[keys[0]].used
	var workers sync.WaitGroup
	for i := 1; i <= 100; i++ {
		workers.Go(func() {
			noteAPIKeyUse(counter, time.Unix(int64(i), 0))
			APIKeyLastUsed(m, keys)
			installKeys(m, keys)
		})
	}
	workers.Wait()
	if counter.Load() != time.Unix(100, 0).UnixNano() || APIKeyLastUsed(m, keys)[keys[0]] != time.Unix(100, 0).UTC().Format(time.RFC3339Nano) {
		t.Fatal("an older authentication overwrote a newer timestamp")
	}
}
