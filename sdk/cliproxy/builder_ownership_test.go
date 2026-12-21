package cliproxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/access"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v6/sdk/access"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func TestFailedBuildPreservesInjectedManagersForRetry(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(dir, ".cli-proxy-api")
	if err := os.MkdirAll(state, 0700); err != nil {
		t.Fatal(err)
	}
	corrupt := filepath.Join(state, "proxy-bindings.json")
	if err := os.WriteFile(corrupt, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	old, next := &config.Config{}, &config.Config{}
	old.APIKeys = []string{"existing-client"}
	next.APIKeys = []string{"replacement-client"}
	keys := sdkaccess.NewManager()
	if _, err := access.ApplyAccessProviders(keys, nil, old); err != nil {
		t.Fatal(err)
	}
	core := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	t.Cleanup(core.StopAutoRefresh)
	builder := NewBuilder().WithConfig(next).WithConfigPath(filepath.Join(dir, "config.yaml")).WithCoreAuthManager(core).WithRequestAccessManager(keys)
	if _, err := builder.Build(); err == nil {
		t.Fatal("corrupt bindings should prevent startup")
	}
	check := func(key string, want bool) {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		r.Header.Set("Authorization", "Bearer "+key)
		result, failure := keys.Authenticate(t.Context(), r)
		if (result != nil && failure == nil) != want {
			t.Errorf("credential policy changed out of order (want accepted=%t)", want)
		}
	}
	check(old.APIKeys[0], true)
	check(next.APIKeys[0], false)
	if err := os.Remove(corrupt); err != nil {
		t.Fatal(err)
	}
	svc, err := builder.Build()
	if err != nil {
		t.Fatalf("retry with the original managers: %v", err)
	}
	t.Cleanup(svc.proxyPoolManager.Stop)
	t.Cleanup(func() { _ = core.CloseFillOrder() })
	check(old.APIKeys[0], false)
	check(next.APIKeys[0], true)
}

type customProbeResolver struct{}

func (customProbeResolver) Resolve(context.Context, *coreauth.Auth) (coreauth.ResolvedProxy, error) {
	return coreauth.ResolvedProxy{Source: "caller", URL: "direct"}, nil
}
func (customProbeResolver) ReportFailure(context.Context, *coreauth.Auth, error) error { return nil }

func TestBuilderPreservesTransportAdapters(t *testing.T) {
	dir := t.TempDir()
	core := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	injected := &http.Transport{}
	core.SetRoundTripperProvider(copilotAccountTransport(func(*coreauth.Auth) http.RoundTripper { return injected }))
	core.SetProxyResolver(customProbeResolver{})
	defer core.CloseExecutors()
	svc, err := NewBuilder().WithConfig(&config.Config{AuthDir: dir}).WithConfigPath(filepath.Join(dir, "config.yaml")).WithCoreAuthManager(core).Build()
	if err != nil {
		t.Fatal(err)
	}
	defer svc.proxyPoolManager.Stop()
	defer core.CloseFillOrder()
	item, err := core.Register(coreauth.WithSkipPersist(t.Context()), &coreauth.Auth{ID: "isolated", Provider: "test"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := core.WithAuthTransport(t.Context(), item)
	if ctx.Value("cliproxy.roundtripper") != injected {
		t.Fatal("custom transport was replaced")
	}
	resolved, err := core.ResolveProxyForProbe(ctx, item)
	if err != nil || resolved.Source != "caller" {
		t.Fatalf("custom resolver was replaced: %v", err)
	}
}

func TestBuilderDefaultFileStorePreservesOwnRoot(t *testing.T) {
	old := sdkAuth.GetTokenStore()
	sdkAuth.RegisterTokenStore(nil)
	defer sdkAuth.RegisterTokenStore(old)
	build := func(root string) *Service {
		cfg := &config.Config{AuthDir: root}
		svc, err := NewBuilder().WithConfig(cfg).WithConfigPath(filepath.Join(root, "config.yaml")).Build()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			svc.proxyPoolManager.Stop()
			svc.coreManager.StopAutoRefresh()
			_ = svc.coreManager.CloseExecutors()
			_ = svc.coreManager.CloseFillOrder()
		})
		return svc
	}
	left, right := t.TempDir(), t.TempDir()
	a, b := build(left), build(right)
	first, _ := a.coreManager.CredentialStoreSnapshot()
	second, _ := b.coreManager.CredentialStoreSnapshot()
	if first == nil || first == second {
		t.Error("service builders shared a mutable file store")
	}
	file := "fixture.json"
	_, err := first.Save(t.Context(), &coreauth.Auth{ID: file, FileName: file, Provider: "test", Metadata: map[string]any{"type": "test"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(left, file)); err != nil {
		t.Error("credential was missing from its owner directory")
	}
	if _, err = os.Stat(filepath.Join(right, file)); !os.IsNotExist(err) {
		t.Error("other service received the credential")
	}
}
