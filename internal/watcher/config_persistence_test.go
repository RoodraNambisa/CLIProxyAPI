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
)

type versionedConfigSink struct {
	path    string
	results chan error
}

func (sink *versionedConfigSink) PersistConfig(ctx context.Context) error {
	_, err := config.ReadConfigForPersistence(ctx, sink.path)
	sink.results <- err
	return nil
}

func (*versionedConfigSink) PersistAuthFiles(context.Context, string, ...string) error { return nil }

func (sink *versionedConfigSink) next(t *testing.T) error {
	t.Helper()
	select {
	case err := <-sink.results:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("configuration persistence did not run")
		return nil
	}
}

func TestConfigPersistenceWatcherDoesNotPublishUnappliedTail(t *testing.T) {
	dir := t.TempDir()
	sink := &versionedConfigSink{path: filepath.Join(dir, "config.yaml"), results: make(chan error, 2)}
	w := &Watcher{configPath: sink.path, authDir: dir, mirroredAuthDir: dir, storePersister: sink}
	first := []byte("debug: true\n---\narchive: first\n")
	second := []byte("debug: true\n---\r\narchive: second\r\n")
	if err := os.WriteFile(sink.path, first, 0600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	w.SetConfigApply(func(next *config.Config) (*config.Config, error) {
		calls++
		if calls == 1 {
			if err := os.WriteFile(sink.path, second, 0600); err != nil {
				return nil, err
			}
		}
		return next, nil
	})
	w.reloadConfigIfChanged()
	if err := sink.next(t); !errors.Is(err, config.ErrConfigSourceChanged) {
		t.Fatalf("unapplied archive was uploaded: %v", err)
	}
	if w.lastConfigHash != strings.Trim(config.SourceETag(first), `"`) {
		t.Fatal("watcher adopted unapplied hash")
	}
	w.reloadConfigIfChanged()
	if err := sink.next(t); err != nil {
		t.Fatalf("applied version was not persisted: %v", err)
	}
	w.reloadConfigIfChanged()
	if calls != 2 || w.lastConfigHash != strings.Trim(config.SourceETag(second), `"`) {
		t.Fatal("a tail-only change was lost or repeatedly applied")
	}
}

func TestConfigPersistenceWatcherRollbackRespectsNewerArchive(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	w := &Watcher{configPath: path, authDir: dir, mirroredAuthDir: dir}
	w.SetConfig(&config.Config{AuthDir: dir, RequestRetry: 7})
	input := []byte("auth-dir: user-setting\ncodex-api-key:\n  - api-key: fixture\n    base-url: https://example.invalid\n... # boundary\r\n# archive only\r\n")
	if err := os.WriteFile(path, input, 0600); err != nil {
		t.Fatal(err)
	}
	var external []byte
	w.SetConfigApply(func(candidate *config.Config) (*config.Config, error) {
		saved, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if candidate.AuthDir != dir || !bytes.Contains(saved, []byte("auth-dir: user-setting")) || bytes.Count(saved, []byte("archive only")) != 1 || !bytes.Contains(saved, []byte("credential-id:")) {
			t.Fatal("credential migration wrote runtime values or duplicated archive comments")
		}
		external = append(saved, []byte("# external\r\n")...)
		if err = os.WriteFile(path, external, 0600); err != nil {
			t.Fatal(err)
		}
		return nil, errors.New("synthetic failure")
	})
	if w.reloadConfig() {
		t.Fatal("failed callback accepted")
	}
	current, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(current, external) || w.config.RequestRetry != 7 {
		t.Fatal("rollback replaced a newer archive or published a failed update")
	}
}
