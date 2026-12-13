package watcher

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	log "github.com/sirupsen/logrus"
)

func writeWatcherConfig(t *testing.T, w *Watcher, source string) {
	t.Helper()
	if err := os.WriteFile(w.configPath, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestConfigReloadUndoDuringApply(t *testing.T) {
	root := t.TempDir()
	w := &Watcher{configPath: filepath.Join(root, "config.yaml"), authDir: root, mirroredAuthDir: root}
	const first = "request-retry: 1\napi-keys: [fixture-first]\n---\narchive: first\n"
	const next = "request-retry: 4\napi-keys: [fixture-next]\n---\narchive: next\n"
	entered := make(chan struct{})
	resume := make(chan struct{})
	done := make(chan struct{})
	calls := 0
	w.SetConfigApply(func(cfg *config.Config) (*config.Config, error) {
		calls++
		if cfg.RequestRetry == 4 {
			close(entered)
			<-resume
		}
		return cfg, nil
	})
	writeWatcherConfig(t, w, first)
	w.reloadConfigIfChanged()
	writeWatcherConfig(t, w, next)
	go func() {
		defer close(done)
		w.reloadConfigIfChanged()
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(resume)
		t.Fatal("reload never reached the runtime")
	}
	writeWatcherConfig(t, w, first)
	// Repeated notifications must coalesce without waiting for the callback.
	for range 5 {
		w.reloadConfigIfChanged()
	}
	close(resume)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("reload did not finish")
	}
	tag := config.SourceETag([]byte(first))
	if calls != 3 || w.config.RequestRetry != 1 || w.config.SourceETag != tag ||
		w.lastConfigHash != strings.Trim(tag, "\"") || len(w.config.APIKeys) != 1 || w.config.APIKeys[0] != "fixture-first" {
		t.Fatal("an undo was skipped or a duplicate notification applied")
	}
}

func TestConfigReloadRetainsConcurrentPublication(t *testing.T) {
	root := t.TempDir()
	w := &Watcher{configPath: filepath.Join(root, "config.yaml"), authDir: root, mirroredAuthDir: root}
	const first = "request-retry: 1\n"
	writeWatcherConfig(t, w, first)
	w.reloadConfigIfChanged()
	writeWatcherConfig(t, w, "request-retry: 2\n")
	external, err := config.ParseConfigBytes([]byte("request-retry: 3\n"))
	if err != nil {
		t.Fatal(err)
	}
	w.SetConfigApply(func(cfg *config.Config) (*config.Config, error) {
		w.SetConfig(external)
		return cfg, nil
	})
	w.reloadConfigIfChanged()
	if w.config != external || w.lastConfigHash != "" {
		t.Fatal("slow callback overwrote a new publication or retained its old hash")
	}
	w.SetConfigApply(nil)
	writeWatcherConfig(t, w, first)
	w.reloadConfigIfChanged()
	if w.config.RequestRetry != 1 {
		t.Fatal("returning to the original stream did not reload after a management publication")
	}
}

func TestConfigReloadRedactsClientKeyErrors(t *testing.T) {
	root := t.TempDir()
	w := &Watcher{configPath: filepath.Join(root, "config.yaml"), authDir: root, mirroredAuthDir: root}
	const key = "private-fixture-client"
	old, err := config.ParseConfigBytes([]byte("api-keys: [" + key + "]\n"))
	if err != nil {
		t.Fatal(err)
	}
	w.SetConfig(old)
	previous := log.StandardLogger().Out
	var out bytes.Buffer
	log.SetOutput(&out)
	defer log.SetOutput(previous)
	for _, source := range []string{
		"api-keys: [fixture-new]\napi-key-groups: [{api-key: " + key + ", providers: [codex]}]\n",
		"api-keys: [fixture-new]\nrequest-retry: " + key + "\n",
	} {
		writeWatcherConfig(t, w, source)
		w.reloadConfigIfChanged()
		if w.config != old || w.lastConfigHash != "" || strings.Contains(out.String(), key) {
			t.Fatal("reload published an invalid stream or disclosed a client key")
		}
	}
}

type configSyncFixture func(context.Context) error

func (persist configSyncFixture) PersistConfig(ctx context.Context) error           { return persist(ctx) }
func (configSyncFixture) PersistAuthFiles(context.Context, string, ...string) error { return nil }

func waitConfigPersistence(t *testing.T, w *Watcher) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		w.configPersistence.mu.Lock()
		running := w.configPersistence.running
		w.configPersistence.mu.Unlock()
		if !running {
			return
		}
		select {
		case <-timeout:
			t.Fatal("persistence worker did not finish")
		case <-tick.C:
		}
	}
}

func TestConfigPersistenceRetriesOnlyFailedVersion(t *testing.T) {
	root := t.TempDir()
	w := &Watcher{configPath: filepath.Join(root, "config.yaml"), authDir: root, mirroredAuthDir: root}
	const stream = "request-retry: 3\n---\narchive: fixture\n"
	uploads, applies := 0, 0
	w.storePersister = configSyncFixture(func(ctx context.Context) error {
		uploads++
		if _, err := config.ReadConfigForPersistence(ctx, w.configPath); err != nil {
			t.Error(err)
		}
		if uploads <= 2 {
			return errors.New("fixture synchronization failure")
		}
		return nil
	})
	w.SetConfigApply(func(cfg *config.Config) (*config.Config, error) {
		applies++
		return cfg, nil
	})
	for range 2 {
		writeWatcherConfig(t, w, stream)
		w.reloadConfigIfChanged()
		waitConfigPersistence(t, w)
	}
	if uploads != 2 {
		t.Fatalf("file event did not retry: %d", uploads)
	}
	for range 2 {
		w.SetConfig(w.config)
		waitConfigPersistence(t, w)
	}
	w.reloadConfigIfChanged()
	waitConfigPersistence(t, w)
	if uploads != 3 || applies != 1 {
		t.Fatalf("uploads=%d applies=%d, want two retries without runtime changes", uploads, applies)
	}
}

func TestConfigPersistenceSupersedesQueuedUploads(t *testing.T) {
	root := t.TempDir()
	w := &Watcher{configPath: filepath.Join(root, "config.yaml"), authDir: root, mirroredAuthDir: root}
	entered, release := make(chan struct{}), make(chan struct{})
	results := make(chan error, 4)
	started := make(chan struct{}, 4)
	w.storePersister = configSyncFixture(func(ctx context.Context) error {
		started <- struct{}{}
		select {
		case <-entered:
		default:
			close(entered)
			<-release
		}
		_, err := config.ReadConfigForPersistence(ctx, w.configPath)
		results <- err
		return err
	})
	writeWatcherConfig(t, w, "debug: false\n---\narchive: first\n")
	w.reloadConfigIfChanged()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("upload did not begin")
	}
	for _, suffix := range []string{"second", "third"} {
		writeWatcherConfig(t, w, "debug: false\n---\narchive: "+suffix+"\n")
		w.reloadConfigIfChanged()
	}
	if len(started) != 1 {
		close(release)
		t.Fatal("overlapping store writes")
	}
	close(release)
	waitConfigPersistence(t, w)
	if len(results) != 2 || !errors.Is(<-results, config.ErrConfigSourceChanged) || <-results != nil {
		t.Fatal("published an unapplied stream or lost the final version")
	}
}

func TestConfigPersistenceStartupMigration(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "auth")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "config.yaml")
	w, err := NewWatcher(path, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Stop() }()
	w.mirroredAuthDir = dir
	sink := &versionedConfigSink{path: path, results: make(chan error, 4)}
	w.storePersister = sink
	const tail = "--- # untouched\r\narchive: true\r\n"
	writeWatcherConfig(t, w, "remote-management: {secret-key: fictional-admin}\n"+tail)
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthDir = dir
	w.SetConfig(cfg)
	accepted, err := config.ReadConfigFile(path)
	if err != nil || !bytes.HasSuffix(accepted, []byte(tail)) || bytes.Contains(accepted, []byte("fictional-admin")) {
		t.Fatal("invalid migration fixture")
	}
	writeWatcherConfig(t, w, string(accepted)+"# external\n")
	w.persistInitialConfigMigration()
	waitConfigPersistence(t, w)
	if len(sink.results) != 0 {
		t.Fatal("startup uploaded a later external edit")
	}
	writeWatcherConfig(t, w, string(accepted))
	if err = w.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = sink.next(t); err != nil {
		t.Fatalf("startup migration was not bound to its version: %v", err)
	}
	waitConfigPersistence(t, w)
	w.persistInitialConfigMigration()
	w.reloadConfigIfChanged()
	waitConfigPersistence(t, w)
	if len(sink.results) != 0 {
		t.Fatal("a successful migration was uploaded repeatedly")
	}
}

func TestConfigReloadContentionRetryIsBounded(t *testing.T) {
	w := &Watcher{}
	defer w.stopConfigReloadTimer()
	state := func() (*time.Timer, uint8) {
		w.configReloadMu.Lock()
		defer w.configReloadMu.Unlock()
		return w.configReloadTimer, w.configReloadRetries
	}
	for attempt := uint8(1); attempt <= 5; attempt++ {
		w.scheduleConfigCheck(true)
		if timer, retries := state(); timer == nil || retries != attempt {
			t.Fatalf("retry %d was lost", attempt)
		}
		w.stopConfigReloadTimer()
	}
	w.scheduleConfigCheck(true)
	if timer, _ := state(); timer != nil {
		t.Fatal("busy file retried indefinitely")
	}
	w.scheduleConfigReload()
	event, retries := state()
	if event == nil || retries != 0 {
		t.Fatal("new event did not reset the retry budget")
	}
	w.scheduleConfigCheck(true)
	if timer, _ := state(); timer != event {
		t.Fatal("retry displaced a pending file event")
	}
	w.stopped.Store(true)
	w.stopConfigReloadTimer()
	w.scheduleConfigCheck(true)
	if timer, _ := state(); timer != nil {
		t.Fatal("stopped watcher scheduled a new callback")
	}
}
