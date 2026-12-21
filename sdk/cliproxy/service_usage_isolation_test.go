package cliproxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor"
	internalusage "github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

type usageServiceFixture struct {
	*Service
	base     string
	client   *http.Client
	observed atomic.Int64
}

func startUsageFixture(t *testing.T, tokens int) *usageServiceFixture {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		usage := fmt.Sprintf(`{"prompt_tokens":%d,"completion_tokens":1,"total_tokens":%d}`, tokens-1, tokens)
		if gjson.GetBytes(body, "stream").Bool() {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: "+`{"id":"example","object":"chat.completion.chunk","model":"fixture","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}],"usage":`+usage+"}\n\ndata: [DONE]\n\n")
		} else {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"id":"example","object":"chat.completion","model":"fixture","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":`+usage+"}")
		}
	}))
	t.Cleanup(upstream.Close)
	dir := t.TempDir()
	cfg := &config.Config{Host: "127.0.0.1", Port: 0, AuthDir: dir, UsageStatisticsEnabled: true, UsageStatisticsPersistenceEnabled: new(false)}
	cfg.ProxyURL = "direct"
	cfg.APIKeys = []string{"fixture-client"}
	core := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	service, err := NewBuilder().WithCoreAuthManager(core).WithConfig(cfg).WithConfigPath(filepath.Join(dir, "config.yaml")).WithIsolatedUsage("").Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	fixture := &usageServiceFixture{Service: service, client: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{}}}
	t.Cleanup(fixture.client.CloseIdleConnections)
	service.RegisterUsagePlugin(serviceUsagePlugin(func(_ context.Context, r coreusage.Record) { fixture.observed.Add(r.Detail.TotalTokens) }))
	service.usageRuntime.Start(t.Context())
	if err = service.prepareAPIServer(); err != nil {
		t.Fatal(err)
	}
	core.RegisterExecutor(executor.NewOpenAICompatExecutor("example", cfg))
	auth, err := core.Register(t.Context(), &coreauth.Auth{ID: "shared", Provider: "example", Status: coreauth.StatusActive, Attributes: map[string]string{"base_url": upstream.URL, "api_key": "fixture", "runtime_only": "true"}})
	if err != nil {
		t.Fatal(err)
	}
	core.ModelDirectory().RegisterClient(auth.ID, "example", []*ModelInfo{{ID: "fixture"}})
	core.RefreshSchedulerEntry(auth.ID)
	service.startupState.MarkReady()
	addr, _, err := service.server.StartListening()
	if err != nil {
		t.Fatal(err)
	}
	fixture.base = "http://" + addr.String()
	return fixture
}

func (f *usageServiceFixture) request(method, path, key, body string) ([]byte, error) {
	req, err := http.NewRequest(method, f.base+path, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("%s returned %d", path, resp.StatusCode)
	}
	return data, err
}

func (f *usageServiceFixture) chat(stream bool) error {
	data, err := f.request("POST", "/v1/chat/completions", "fixture-client", fmt.Sprintf(`{"model":"fixture","messages":[{"role":"user","content":"example"}],"stream":%t}`, stream))
	if err != nil {
		return err
	}
	if !strings.Contains(string(data), "ok") {
		return fmt.Errorf("missing response content")
	}
	return nil
}

func (f *usageServiceFixture) check(t *testing.T, expected int64, enabled bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := f.usageRuntime.Dispatcher().Barrier(ctx); err != nil {
		t.Fatal(err)
	}
	body, err := f.request("GET", "/v0/management/usage/meta", "fixture-admin", "")
	if err != nil {
		t.Fatal(err)
	}
	var got struct{ Usage internalusage.MetaSnapshot }
	if err = json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got.Usage.TotalTokens != expected || got.Usage.Enabled != enabled {
		t.Fatalf("got %d tokens and enabled %t, want %d and %t", got.Usage.TotalTokens, got.Usage.Enabled, expected, enabled)
	}
}

func TestUsageCollectionUnaffectedByRejectedCredentialSync(t *testing.T) {
	t.Setenv("MANAGEMENT_PASSWORD", "fixture-admin")
	t.Setenv("WRITABLE_PATH", t.TempDir())
	f := startUsageFixture(t, 3)
	next := *f.cfg
	next.UsageStatisticsEnabled = false
	next.CodexKey = []config.CodexKey{{APIKey: "fixture", BaseURL: "https://fixture.invalid"}}
	rejected := errors.New("credential synchronization rejected")
	calls := 0
	f.watcher = &WatcherWrapper{
		setConfig: func(*config.Config) {},
		refreshConfiguredAuths: func(context.Context) error {
			calls++
			if !f.usageStatisticsStore().Enabled() {
				t.Error("an uncommitted update disabled usage")
			}
			if calls == 1 {
				return rejected
			}
			return nil
		},
	}
	result, err := f.ApplyRuntimeConfig(t.Context(), &next)
	if !errors.Is(err, rejected) || result.Applied || calls != 2 {
		t.Fatalf("unexpected rollback: %v, calls %d", err, calls)
	}
	if err := f.chat(true); err != nil {
		t.Fatal(err)
	}
	f.check(t, 3, true)
}

func TestUsageIsolationAcrossRunningServices(t *testing.T) {
	t.Setenv("MANAGEMENT_PASSWORD", "fixture-admin")
	t.Setenv("WRITABLE_PATH", t.TempDir())
	left, right := startUsageFixture(t, 3), startUsageFixture(t, 11)
	if left.usageStatisticsFilePath() == right.usageStatisticsFilePath() {
		t.Fatal("instance histories share a path")
	}
	var clients sync.WaitGroup
	for i := 0; i < 8; i++ {
		for _, f := range []*usageServiceFixture{left, right} {
			clients.Go(func() {
				if err := f.chat(i%2 == 0); err != nil {
					t.Error(err)
				}
			})
		}
	}
	clients.Wait()
	left.check(t, 24, true)
	right.check(t, 88, true)
	if left.observed.Load() != 24 || right.observed.Load() != 88 {
		t.Fatal("cross-service plugin delivery")
	}
	if err := left.chat(true); err != nil {
		t.Fatal(err)
	}
	cleared, err := left.request(http.MethodDelete, "/v0/management/usage", "fixture-admin", "")
	if err != nil {
		t.Fatal(err)
	}
	if gjson.GetBytes(cleared, "total_tokens_before").Int() != 27 || !gjson.GetBytes(cleared, "cleared").Bool() {
		t.Fatal("clear did not synchronize the service dispatcher")
	}
	left.check(t, 0, true)
	right.check(t, 88, true)
	if _, err := os.Stat(internalusage.StatisticsFilePath(left.cfg)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("clear touched shared storage: %v", err)
	}
	next := *left.cfg
	next.UsageStatisticsEnabled = false
	if err := left.server.UpdateClients(&next); err != nil {
		t.Fatal(err)
	}
	if err := left.chat(false); err != nil {
		t.Fatal(err)
	}
	left.check(t, 0, false)
	right.check(t, 88, true)
	if err := left.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if left.usageRuntime.Dispatcher().TryPublish(t.Context(), coreusage.Record{}) {
		t.Fatal("dispatcher accepted after shutdown")
	}
	if err := right.chat(true); err != nil {
		t.Fatal(err)
	}
	right.check(t, 99, true)
	if right.observed.Load() != 99 {
		t.Fatal("shutdown of one service stopped the other plugin")
	}
}

func TestIndependentUsageSnapshotsSurviveRestart(t *testing.T) {
	shared := t.TempDir()
	t.Setenv("WRITABLE_PATH", shared)
	cfg := &config.Config{UsageStatisticsEnabled: true, UsageStatisticsPersistenceEnabled: new(true)}
	open := func(dir string) *Service {
		s := &Service{cfg: cfg, usageRuntime: internalusage.NewServiceRuntime(dir), coreManager: coreauth.NewManagerWithIsolatedModels(nil, nil, nil)}
		if _, err := s.coreManager.Register(t.Context(), &coreauth.Auth{ID: "same", Provider: "example", Index: "same", Status: coreauth.StatusActive}); err != nil {
			t.Fatal(err)
		}
		s.startUsageRestore()
		select {
		case <-s.usageRestore.done:
		case <-time.After(5 * time.Second):
			t.Fatal("restore stalled")
		}
		return s
	}
	dirA, dirB := filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")
	a, b := open(dirA), open(dirB)
	add := func(s *Service, tokens int64) {
		a, ok := s.coreManager.GetByID("same")
		if !ok {
			t.Fatal("missing test credential")
		}
		s.usageRuntime.Dispatcher().Publish(t.Context(), coreusage.Record{APIKey: "fixture", Model: "same", AuthIndex: a.EnsureIndex(), Detail: coreusage.Detail{TotalTokens: tokens}})
	}
	closeService := func(s *Service) {
		t.Helper()
		if err := s.shutdownUsage(s.usageRuntime.Drain); err != nil {
			t.Fatal(err)
		}
	}
	add(a, 7)
	add(b, 11)
	closeService(a)
	add(b, 12)
	closeService(b)
	for dir, want := range map[string]int64{dirA: 7, dirB: 23} {
		s := open(dir)
		if got := s.usageStatisticsStore().Meta().TotalTokens; got != want {
			t.Errorf("restored %d, want %d", got, want)
		}
		closeService(s)
	}
	if _, err := os.Stat(internalusage.StatisticsFilePath(cfg)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected shared file: %v", err)
	}
}

func TestScopedUsagePluginCanInitiateShutdown(t *testing.T) {
	s := &Service{cfg: &config.Config{UsageStatisticsEnabled: true}, usageRuntime: internalusage.NewRuntime(nil)}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	callback := make(chan error, 1)
	s.RegisterUsagePlugin(serviceUsagePlugin(func(context.Context, coreusage.Record) { callback <- s.Shutdown(ctx) }))
	s.usageRuntime.Dispatcher().Publish(ctx, coreusage.Record{APIKey: "example", Model: "example", Detail: coreusage.Detail{TotalTokens: 5}})
	select {
	case err := <-callback:
		if !errors.Is(err, coreusage.ErrPluginWouldBlock) {
			t.Fatalf("callback result: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("self wait")
	}
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if s.usageStatisticsStore().Meta().TotalTokens != 5 {
		t.Fatal("shutdown lost accepted work")
	}
}

func TestUsageReconcileDistinguishesUnknownFromEmptyDirectory(t *testing.T) {
	s := &Service{cfg: &config.Config{UsageStatisticsEnabled: true}, usageRuntime: internalusage.NewRuntime(internalusage.NewRequestStatistics())}
	defer s.usageRuntime.Drain(context.Background())
	stats := s.usageStatisticsStore()
	stats.Record(t.Context(), coreusage.Record{APIKey: "example", AuthIndex: "gone", Model: "sample", Detail: coreusage.Detail{TotalTokens: 4}})
	if removed := s.reconcileUsageStatistics("no-directory"); removed != 0 || stats.Meta().TotalTokens != 4 {
		t.Fatal("unavailable directory discarded usage")
	}
	s.coreManager = coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	if _, err := s.coreManager.Register(t.Context(), &coreauth.Auth{ID: "gone", Provider: "example", Index: "gone"}); err != nil {
		t.Fatal(err)
	}
	if err := s.coreManager.Delete(t.Context(), "gone"); err != nil {
		t.Fatal(err)
	}
	if removed := s.reconcileUsageStatistics("removed"); removed != 1 || stats.Meta().TotalTokens != 0 {
		t.Fatal("known removal was not reconciled")
	}
}
