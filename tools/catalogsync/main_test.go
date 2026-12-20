package main

import (
	"encoding/json"
	"os"
	"path/filepath"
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
