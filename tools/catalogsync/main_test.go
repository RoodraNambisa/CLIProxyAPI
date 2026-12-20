package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestBundledCatalogRevision(t *testing.T) {
	dir := filepath.Join("..", "..", outputDir)
	body, err := os.ReadFile(filepath.Join(dir, "catalog.lock.json"))
	if err != nil {
		t.Fatal(err)
	}
	var lock manifest
	if errDecode := json.Unmarshal(body, &lock); errDecode != nil {
		t.Fatal(errDecode)
	}
	if len(lock.Revision) != 40 || len(lock.Files) != len(catalogs) {
		t.Fatal("invalid catalog lock")
	}
	for _, name := range catalogs {
		data, errRead := os.ReadFile(filepath.Join(dir, name))
		if errRead != nil {
			t.Fatal(errRead)
		}
		f := lock.Files[name]
		if digest(data) != f.Bundled || len(f.Source) != 64 || (name != "models.json" && f.Source != f.Bundled) {
			t.Errorf("%s differs from the locked catalog; run go run ./tools/catalogsync -source <checkout>", name)
		}
	}
}

func TestImportDropsOnlyExcludedSettings(t *testing.T) {
	input := []byte(`{"codex-free":[{"config":{"override_header":{},"keep":9007199254740993}}],"codex-plus":[{"config":{"override_header":{}}}],"codex-pro":[{}],"codex-team":[{}],"gemini-cli":[{}],"gemini":[{"future":true}]}`)
	output, err := prepare("models.json", input)
	if err != nil {
		t.Fatal(err)
	}
	got := string(output)
	for _, absent := range []string{"override_header", "gemini-cli"} {
		if strings.Contains(got, absent) {
			t.Fatal(absent)
		}
	}
	for _, present := range []string{"9007199254740993", "future", "gemini"} {
		if !strings.Contains(got, present) {
			t.Fatal(present)
		}
	}
	if _, err = prepare("models.json", []byte("{}")); err == nil {
		t.Fatal("accepted incomplete source")
	}
}

func TestReviewExactRevisionWithoutEditing(t *testing.T) {
	source, out := t.TempDir(), t.TempDir()
	write := func(dir, name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = source
		cmd.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_AUTHOR_NAME=Fixture", "GIT_COMMITTER_NAME=Fixture", "GIT_AUTHOR_EMAIL=fixture@example.invalid", "GIT_COMMITTER_EMAIL=fixture@example.invalid")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("fixture: %s: %v", output, err)
		}
	}
	git("init", "-q")
	write(source, catalogs[0], `{"codex-free":[{}],"codex-plus":[{}],"codex-pro":[{}],"codex-team":[{}]}`)
	write(source, catalogs[1], `{"models":[{"slug":"test"}]}`)
	write(source, catalogs[2], `{"devin":[{"id":"fixture"}]}`)
	git("add", "-f", ".")
	git("commit", "-qm", "fixture")
	if err := syncCatalogs(source, "HEAD", out, false); err != nil {
		t.Fatal(err)
	}
	write(source, catalogs[0], "uncommitted changes")
	if err := syncCatalogs(source, "HEAD", out, true); err != nil {
		t.Fatal(err)
	}
	for _, name := range append(slices.Clone(catalogs), "catalog.lock.json") {
		write(out, name, "local")
		if err := syncCatalogs(source, "HEAD", out, true); err == nil {
			t.Fatalf("%s changed without detection", name)
		}
		if data, err := os.ReadFile(filepath.Join(out, name)); err != nil || string(data) != "local" {
			t.Fatal("check changed output")
		}
		if err := syncCatalogs(source, "HEAD", out, false); err != nil {
			t.Fatal(err)
		}
	}
}
