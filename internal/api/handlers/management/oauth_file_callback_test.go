package management

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestLegacyCallbackKeepsNonFilesUntouched(t *testing.T) {
	dir := t.TempDir()
	const state = "callback-nonfile"
	name := filepath.Join(dir, ".oauth-codex-"+state+".oauth")
	if err := os.Mkdir(name, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := readLegacyOAuthCallback(dir, "codex", state); err == nil {
		t.Fatal("unexpected directory accepted")
	}
	if info, err := os.Lstat(name); err != nil || !info.IsDir() {
		t.Fatal("directory removed")
	}
}

func TestLegacyCallbackDoesNotReadLink(t *testing.T) {
	dir := t.TempDir()
	const state = "callback-link"
	path := filepath.Join(dir, ".oauth-codex-"+state+".oauth")
	source := filepath.Join(dir, "other")
	data, _ := json.Marshal(oauthCallback{State: state, Code: "example"})
	if err := os.WriteFile(source, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(source, path); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if _, err := readLegacyOAuthCallback(dir, "codex", state); err == nil {
		t.Error("unexpected link accepted")
	}
	if info, err := os.Lstat(path); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Error("link removed")
	}
}

func TestLegacyCallbackOneReaderPerPublication(t *testing.T) {
	dir := t.TempDir()
	const state = "callback-contention"
	data, _ := json.Marshal(oauthCallback{State: state, Code: "example"})
	if err := os.WriteFile(filepath.Join(dir, ".oauth-codex-"+state+".oauth"), data, 0600); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make(chan error, 16)
	for range cap(results) {
		wg.Go(func() { <-start; _, err := readLegacyOAuthCallback(dir, "codex", state); results <- err })
	}
	close(start)
	wg.Wait()
	close(results)
	accepted := 0
	for err := range results {
		if err == nil {
			accepted++
			continue
		}
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected read error: %v", err)
		}
	}
	if accepted != 1 {
		t.Errorf("consumed %d times", accepted)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Error("completed callbacks left in directory")
	}
}

func TestLegacyCallbackCleansOnlyClaimedPublication(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	const name = ".oauth-codex-fixture.oauth"
	const claim = ".oauth-read-fixture.oauth"
	if err = root.WriteFile(claim, []byte(`{"state":"fixture","error":"ignored","code":"discard"}`), 0600); err != nil {
		t.Fatal(err)
	}
	replacement := []byte(`{"state":"fixture","code":"second"}`)
	if err = root.WriteFile(name, replacement, 0600); err != nil {
		t.Fatal(err)
	}
	value, err := consumeLegacyCallback(root, claim)
	if err != nil || value.Error != "authorization_denied" || value.Code != "" {
		t.Fatal("unexpected callback error projection")
	}
	if _, err := root.Stat(claim); !os.IsNotExist(err) {
		t.Fatal("claimed callback was not cleaned")
	}
	if now, err := root.ReadFile(name); err != nil || string(now) != string(replacement) {
		t.Fatal("new publication changed")
	}
}

func TestLegacyCallbackRejectsAndClearsUnreadablePayloads(t *testing.T) {
	for _, raw := range [][]byte{[]byte("{"), make([]byte, (1<<20)+1)} {
		dir := t.TempDir()
		path := filepath.Join(dir, ".oauth-codex-fixture.oauth")
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := readLegacyOAuthCallback(dir, "codex", "fixture"); !errors.Is(err, errLegacyCallbackInvalid) {
			t.Fatalf("invalid callback result: %v", err)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatal("invalid callback left in directory")
		}
	}
}
