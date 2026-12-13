package store

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"golang.org/x/text/encoding/unicode"
	"gopkg.in/yaml.v3"
)

const mirrorTail = "... # boundary\r\n# archive only\r\n--- # backup\r\n  # keep indent\r\nrequest-retry: invalid-as-runtime\r\nnote: &value 18446744073709551615\r\ncopy: *value\r\n--- [0, false]"
const mirrorDocument = "\xef\xbb\xbf---\r\nrequest-retry: 1 # original\r\nfuture: |\r\n  --- block\r\n  # text\r\n" + mirrorTail

func fixtureConfigPath(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config", "config.yaml")
	if data != nil {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func requireMirrorBytes(t *testing.T, path string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("mirror changed (%d bytes, want %d): %v", len(got), len(want), err)
	}
}

func mirrorPG(t *testing.T, backend *postgresStoreTestBackend, local []byte) *PostgresStore {
	t.Helper()
	return &PostgresStore{db: newPostgresStoreTestSQLDB(t, backend), cfg: PostgresStoreConfig{ConfigTable: defaultConfigTable}, configPath: fixtureConfigPath(t, local)}
}

func TestConfigMirrorPostgresRoundTrip(t *testing.T) {
	for name, source := range map[string]string{"stream": mirrorDocument, "legacy": "request-retry: 1\r\n# one\r\n", "cr": "request-retry: 1\r---\rarchive: 2\r"} {
		t.Run(name, func(t *testing.T) {
			backend := &postgresStoreTestBackend{queryColumns: []string{"content"}, queryRows: [][]driver.Value{{source}}}
			store := mirrorPG(t, backend, []byte("debug: true\n"))
			if err := store.syncConfigFromDatabase(t.Context(), ""); err != nil {
				t.Fatal(err)
			}
			requireMirrorBytes(t, store.configPath, []byte(source))
			cfg, err := config.LoadConfig(store.configPath)
			if err != nil || cfg.RequestRetry != 1 || cfg.SourceETag != config.SourceETag([]byte(source)) {
				t.Fatalf("wrong active document: %v", err)
			}
			if err = store.PersistConfig(t.Context()); err != nil || len(backend.execCallsSnapshot()) != 0 {
				t.Fatal("unchanged content was republished")
			}
			updated, err := config.UpdateConfigYAML([]byte(source), []string{"request-retry"}, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: "0"}, false)
			if err != nil {
				t.Fatal(err)
			}
			if err = config.WriteConfigFileFromSnapshot(store.configPath, []byte(source), updated); err != nil {
				t.Fatal(err)
			}
			if err = store.PersistConfig(t.Context()); err != nil {
				t.Fatal(err)
			}
			calls := backend.execCallsSnapshot()
			if len(calls) != 1 || !strings.Contains(calls[0].query, `content COLLATE "C" = $3`) || calls[0].args[1].Value != string(updated) || calls[0].args[2].Value != source {
				t.Fatal("SQL did not compare and publish the complete original and edited streams")
			}
			if name == "stream" && (!bytes.HasSuffix(updated, []byte(mirrorTail)) || bytes.Count(updated, []byte("archive only")) != 1) {
				t.Fatal("archive entered the first document")
			}
			reopened := mirrorPG(t, &postgresStoreTestBackend{queryColumns: []string{"content"}, queryRows: [][]driver.Value{{calls[0].args[1].Value}}}, nil)
			if err = reopened.syncConfigFromDatabase(t.Context(), ""); err != nil {
				t.Fatal(err)
			}
			requireMirrorBytes(t, reopened.configPath, updated)
		})
	}
}

func TestConfigMirrorPostgresSeedAndErrors(t *testing.T) {
	backend := &postgresStoreTestBackend{queryColumns: []string{"content"}}
	store := mirrorPG(t, backend, nil)
	path := fixtureConfigPath(t, []byte(mirrorDocument))
	if err := store.syncConfigFromDatabase(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	calls := backend.execCallsSnapshot()
	if len(calls) != 1 || !strings.Contains(calls[0].query, "DO NOTHING") || calls[0].args[1].Value != mirrorDocument {
		t.Fatal("unsafe seed or modified bytes")
	}
	requireMirrorBytes(t, store.configPath, []byte(mirrorDocument))
	for _, bad := range []string{"debug: true\n---\nbad: [sensitive-placeholder\n", "debug: false\n---\nfield: 1\nfield: 2\n", "request-retry: sensitive-placeholder\n"} {
		backend := &postgresStoreTestBackend{queryColumns: []string{"content"}, queryRows: [][]driver.Value{{bad}}}
		store := mirrorPG(t, backend, []byte(mirrorDocument))
		if err := store.syncConfigFromDatabase(t.Context(), ""); err == nil || strings.Contains(err.Error(), "sensitive-placeholder") {
			t.Fatalf("unsafe download error: %v", err)
		}
		requireMirrorBytes(t, store.configPath, []byte(mirrorDocument))
		if err := os.WriteFile(store.configPath, []byte(bad), 0600); err != nil {
			t.Fatal(err)
		}
		if err := store.PersistConfig(t.Context()); err == nil || strings.Contains(err.Error(), "sensitive-placeholder") {
			t.Fatalf("unsafe upload error: %v", err)
		}
		if len(backend.execCallsSnapshot()) != 0 {
			t.Fatal("invalid upload reached SQL")
		}
	}
}

func TestConfigMirrorPostgresRejectsNonTextOrIncompleteFile(t *testing.T) {
	backend := &postgresStoreTestBackend{queryColumns: []string{"content"}}
	store := mirrorPG(t, backend, nil)
	data, err := unicode.UTF16(unicode.LittleEndian, unicode.UseBOM).NewEncoder().Bytes([]byte("debug: true\n---\na: 1\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	store.configPath = fixtureConfigPath(t, data)
	if err = store.PersistConfig(t.Context()); err == nil || !strings.Contains(err.Error(), "UTF-8") {
		t.Fatalf("lossy TEXT upload accepted: %v", err)
	}
	requireMirrorBytes(t, store.configPath, data)
	for _, empty := range []string{"", " \n\t"} {
		if err = os.WriteFile(store.configPath, []byte(empty), 0600); err != nil {
			t.Fatal(err)
		}
		if err = store.PersistConfig(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err = os.Remove(store.configPath); err != nil {
		t.Fatal(err)
	}
	if err = store.PersistConfig(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(backend.execCallsSnapshot()) != 0 {
		t.Fatal("a temporary unlink or truncate removed the remote config")
	}
}

func TestConfigMirrorPostgresLocalEditDuringRead(t *testing.T) {
	wait, proceed := make(chan struct{}, 1), make(chan struct{})
	backend := &postgresStoreTestBackend{queryColumns: []string{"content"}, queryRows: [][]driver.Value{{mirrorDocument}}, listRowStarted: wait, listRowContinue: proceed}
	store := mirrorPG(t, backend, []byte("debug: true\n"))
	done := make(chan error, 1)
	go func() { done <- store.syncConfigFromDatabase(t.Context(), "") }()
	select {
	case <-wait:
	case <-time.After(5 * time.Second):
		close(proceed)
		t.Fatal("database read did not start")
	}
	edit := []byte("debug: true\n---\neditor: wins\n")
	errWrite := os.WriteFile(store.configPath, edit, 0600)
	close(proceed)
	if errWrite != nil {
		t.Fatal(errWrite)
	}
	if err := <-done; !errors.Is(err, config.ErrConfigSourceChanged) {
		t.Fatalf("lost local edit: %v", err)
	}
	requireMirrorBytes(t, store.configPath, edit)
}

func TestConfigMirrorPostgresFailedWriteKeepsBaseline(t *testing.T) {
	backend := &postgresStoreTestBackend{queryColumns: []string{"content"}, queryRows: [][]driver.Value{{mirrorDocument}}, execErrors: []error{errors.New("sensitive-placeholder")}}
	store := mirrorPG(t, backend, nil)
	if err := store.syncConfigFromDatabase(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	updated := []byte(strings.Replace(mirrorDocument, "archive only", "edited archive", 1))
	if err := os.WriteFile(store.configPath, updated, 0600); err != nil {
		t.Fatal(err)
	}
	if err := store.PersistConfig(t.Context()); err == nil || strings.Contains(err.Error(), "sensitive-placeholder") {
		t.Fatalf("unsafe error: %v", err)
	}
	if err := store.PersistConfig(t.Context()); err != nil {
		t.Fatal(err)
	}
	calls := backend.execCallsSnapshot()
	if len(calls) != 2 || calls[1].args[2].Value != mirrorDocument || calls[1].args[1].Value != string(updated) {
		t.Fatal("retry advanced the failed baseline")
	}
}

func TestConfigMirrorGitSnapshotPublication(t *testing.T) {
	source := []byte(mirrorDocument)
	path := fixtureConfigPath(t, source)
	base := gitConfigBase{repo: filepath.Dir(filepath.Dir(path)), tag: gitConfigTag([]byte("old"))}
	noSend := func(authFileSnapshot) error { t.Fatal("stale snapshot was sent"); return nil }
	ctx := config.WithConfigSourceETag(t.Context(), config.SourceETag(source))
	if err := base.publish(ctx, source, source, []byte("old\n---\npeer: true\n"), false, noSend); !errors.Is(err, errRemoteConfigChanged) {
		t.Fatal("remote tail was overwritten")
	}
	rejected := errors.New("rejected")
	if err := base.publish(ctx, source, source, []byte("old"), false, func(authFileSnapshot) error { return rejected }); !errors.Is(err, rejected) || base.tag != gitConfigTag([]byte("old")) {
		t.Fatal("failed upload advanced the baseline")
	}
	other := []byte("request-retry: 9\n---\nchanged: true\n")
	if err := base.publish(ctx, source, source, []byte("old"), false, func(file authFileSnapshot) error {
		if err := os.WriteFile(path, other, 0600); err != nil {
			return err
		}
		if !file.exists || !bytes.Equal(file.data, []byte(mirrorDocument)) {
			t.Fatal("working-tree edit replaced the verified snapshot")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	requireMirrorBytes(t, path, other)
	if err := base.publish(ctx, source, other, source, false, noSend); !errors.Is(err, config.ErrConfigSourceChanged) {
		t.Fatal("a delayed watcher uploaded another generation")
	}
}

func TestConfigMirrorGitCheckoutGuard(t *testing.T) {
	original := []byte(mirrorDocument)
	damaged := []byte("debug: true\n---\ninvalid: [\n")
	path := fixtureConfigPath(t, damaged)
	if err := checkGitConfigCheckout(path, original, original, damaged, damaged); err == nil {
		t.Fatal("broken checkout accepted")
	}
	requireMirrorBytes(t, path, original)
	if err := checkGitConfigCheckout(path, nil, nil, nil, original); !errors.Is(err, config.ErrConfigSourceChanged) {
		t.Fatal("startup would seed over a tracked config")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(fixtureConfigPath(t, original), path); err != nil {
		t.Skip("symlinks unsupported")
	}
	if _, err := readGitConfigFile(context.Background(), filepath.Dir(filepath.Dir(path))); err == nil {
		t.Fatal("symlink accepted as upload source")
	}
}

func TestConfigMirrorGitCheckoutDistinguishesFiltersAndUserEdits(t *testing.T) {
	raw := []byte(mirrorDocument)
	filtered := bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n"))
	path := fixtureConfigPath(t, filtered)
	if err := checkGitConfigCheckout(path, nil, nil, filtered, raw); err != nil {
		t.Fatal(err)
	}
	requireMirrorBytes(t, path, raw)

	if err := os.WriteFile(path, filtered, 0600); err != nil {
		t.Fatal(err)
	}
	if err := checkGitConfigCheckout(path, filtered, raw, filtered, raw); err != nil {
		t.Fatal(err)
	}
	requireMirrorBytes(t, path, filtered)

	newHead := bytes.Replace(raw, []byte("archive only"), []byte("remote editor"), 1)
	dirty := bytes.Replace(raw, []byte("archive only"), []byte("local editor"), 1)
	if err := os.WriteFile(path, newHead, 0600); err != nil {
		t.Fatal(err)
	}
	if err := checkGitConfigCheckout(path, dirty, raw, newHead, newHead); !errors.Is(err, errRemoteConfigChanged) {
		t.Fatal("concurrent checkout accepted")
	}
	requireMirrorBytes(t, path, dirty)
	later := append(bytes.Clone(raw), []byte("\n# latest change\n")...)
	if err := os.WriteFile(path, later, 0600); err != nil {
		t.Fatal(err)
	}
	if err := checkGitConfigCheckout(path, dirty, raw, later, newHead); !errors.Is(err, errRemoteConfigChanged) {
		t.Fatal("independent editor was not protected")
	}
	requireMirrorBytes(t, path, later)
}

func TestConfigMirrorPostgresDelayedWriterSkipsAnotherVersion(t *testing.T) {
	original := []byte(mirrorDocument)
	backend := &postgresStoreTestBackend{queryColumns: []string{"content"}, queryRows: [][]driver.Value{{mirrorDocument}}}
	store := mirrorPG(t, backend, nil)
	if err := store.syncConfigFromDatabase(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	ctx := config.WithConfigSourceETag(t.Context(), config.SourceETag(original))
	store.configMirror.mu.Lock()
	done := make(chan error, 1)
	go func() { done <- store.PersistConfig(ctx) }()
	edited := append(bytes.Clone(original), []byte("\n# pending\n")...)
	errWrite := config.WriteConfigFileFromSnapshot(store.configPath, original, edited)
	store.configMirror.mu.Unlock()
	if errWrite != nil {
		t.Fatal(errWrite)
	}
	if err := <-done; !errors.Is(err, config.ErrConfigSourceChanged) {
		t.Fatalf("expected stale generation, got %v", err)
	}
	if len(backend.execCallsSnapshot()) != 0 {
		t.Fatal("delayed save wrote a different local generation")
	}
	if err := store.PersistConfig(config.WithConfigSourceETag(t.Context(), config.SourceETag(edited))); err != nil {
		t.Fatal(err)
	}
	if calls := backend.execCallsSnapshot(); len(calls) != 1 || calls[0].args[1].Value != string(edited) {
		t.Fatal("the valid follow-up version was skipped")
	}
}
