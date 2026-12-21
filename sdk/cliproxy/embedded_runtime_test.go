package cliproxy

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"golang.org/x/crypto/bcrypt"
)

type embeddedFixture struct {
	*Service
	client            *http.Client
	base, secret, dir string
}

func startEmbeddedFixture(t *testing.T, name string) *embeddedFixture {
	t.Helper()
	dir := t.TempDir()
	key := "fixture-" + name
	hash, err := bcrypt.GenerateFromPassword([]byte(key), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Host: "127.0.0.1", Port: 0, AuthDir: filepath.Join(dir, "auth"), LoggingToFile: true, UsageStatisticsEnabled: true, UsageStatisticsPersistenceEnabled: new(false)}
	cfg.RemoteManagement.SecretKey = string(hash)
	cfg.RemoteManagement.LiveLogs.Enabled = true
	path := filepath.Join(dir, "config.yaml")
	svc, err := NewIsolatedBuilder().WithConfig(cfg).WithConfigPath(path).Build()
	if err != nil {
		t.Fatal(err)
	}
	cfg.RemoteManagement.SecretKey = ""
	cfg.RemoteManagement.LiveLogs.Enabled = false
	if svc.cfg.RemoteManagement.SecretKey == "" || !svc.cfg.RemoteManagement.LiveLogs.Enabled {
		t.Fatal("caller mutated service config")
	}
	t.Cleanup(func() {
		if err := svc.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	svc.usageRuntime.Start(t.Context())
	if err := svc.prepareAPIServer(); err != nil {
		t.Fatal(err)
	}
	svc.startupState.MarkReady()
	addr, _, err := svc.server.StartListening()
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{}}
	t.Cleanup(client.CloseIdleConnections)
	return &embeddedFixture{Service: svc, client: client, base: "http://" + addr.String(), dir: dir, secret: key}
}

func (f *embeddedFixture) get(t *testing.T, path, key string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "GET", f.base+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := f.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func TestIsolatedServicesKeepManagementAndReloadLocal(t *testing.T) {
	t.Setenv("MANAGEMENT_PASSWORD", "unrelated-host-fixture")
	hostLive := logging.GlobalLiveLogBroker().Enabled()
	a, b := startEmbeddedFixture(t, "left"), startEmbeddedFixture(t, "right")
	if a.ModelRegistry() == b.ModelRegistry() || a.ModelRegistry() == GlobalModelRegistry() || a.usageStatisticsStore() == b.usageStatisticsStore() {
		t.Fatal("shared owner")
	}
	a.ModelRegistry().RegisterClient("shared", "example", []*ModelInfo{{ID: "first"}})
	b.ModelRegistry().RegisterClient("shared", "example", []*ModelInfo{{ID: "second"}})
	if a.ModelRegistry().ClientSupportsModel("shared", "second") || !b.ModelRegistry().ClientSupportsModel("shared", "second") {
		t.Fatal("model namespace crossed services")
	}
	const status = "/v0/management/startup/status"
	for _, f := range []*embeddedFixture{a, b} {
		if got := f.get(t, status, f.secret); got != http.StatusOK {
			t.Fatalf("own management key returned %d", got)
		}
		if got := f.get(t, status, "unrelated-host-fixture"); got != http.StatusUnauthorized {
			t.Fatalf("host secret returned %d", got)
		}
	}
	if got := a.get(t, status, b.secret); got != http.StatusUnauthorized {
		t.Fatalf("peer secret returned %d", got)
	}
	a.get(t, "/fixture-left", "")
	b.get(t, "/fixture-right", "")
	logFile := func(f *embeddedFixture) string {
		bytes, err := os.ReadFile(filepath.Join(f.dir, ".cli-proxy-api", "logs", "config.yaml", logging.MainLogName))
		if err != nil {
			t.Fatal(err)
		}
		return string(bytes)
	}
	if left, right := logFile(a), logFile(b); !strings.Contains(left, "fixture-left") || strings.Contains(right, "fixture-left") || !strings.Contains(right, "fixture-right") || strings.Contains(left, "fixture-right") {
		t.Fatal("access logs not isolated")
	}
	next, err := config.Clone(a.currentConfig())
	if err != nil {
		t.Fatal(err)
	}
	next.RemoteManagement.LiveLogs.Enabled = false
	next.LoggingToFile = false
	next.DisableCooling = true
	if _, err = a.ApplyRuntimeConfig(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	if b.currentConfig().DisableCooling || !b.currentConfig().LoggingToFile || logging.GlobalLiveLogBroker().Enabled() != hostLive {
		t.Fatal("peer or process policy changed on reload")
	}
	if err = a.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if b.get(t, status, b.secret) != http.StatusOK || !b.ModelRegistry().ClientSupportsModel("shared", "second") {
		t.Fatal("peer shutdown took the live service down")
	}
	req, err := http.NewRequestWithContext(t.Context(), "GET", b.base+"/v0/management/logs/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+b.secret)
	stream, err := b.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()
	if stream.StatusCode != http.StatusOK {
		t.Fatalf("live stream status=%d", stream.StatusCode)
	}
	b.get(t, "/fixture-after-shutdown", "")
	next, err = config.Clone(b.currentConfig())
	if err != nil {
		t.Fatal(err)
	}
	next.RemoteManagement.LiveLogs.Enabled = false
	if _, err = b.ApplyRuntimeConfig(t.Context(), next); err != nil {
		t.Fatal(err)
	}
	events, err := io.ReadAll(stream.Body)
	if err != nil || strings.Contains(string(events), "fixture-left") || !strings.Contains(string(events), "fixture-right") {
		t.Fatalf("misrouted retained events, bytes=%d err=%v", len(events), err)
	}
}
