// Command catalogsync imports an exact router-for-me/models commit. It never
// fetches a moving branch as part of a build or edits operator configuration.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tidwall/sjson"
)

const outputDir = "internal/registry/models"

var catalogs = []string{"models.json", "codex_client_models.json", "devin_models.json"}

type manifest struct {
	Revision string                `json:"revision"`
	Files    map[string]fileDigest `json:"files"`
}

type fileDigest struct {
	Source  string `json:"source_sha256"`
	Bundled string `json:"bundled_sha256"`
}

func digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func main() {
	source := flag.String("source", "", "local router-for-me/models Git checkout")
	ref := flag.String("ref", "HEAD", "commit to import from the checkout")
	check := flag.Bool("check", false, "compare all bundled files and the manifest without writing")
	flag.Parse()
	if *source == "" || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := syncCatalogs(*source, *ref, outputDir, *check); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func syncCatalogs(source, ref, dir string, check bool) error {
	rev, err := exec.Command("git", "-C", source, "rev-parse", "--verify", "--end-of-options", ref+"^{commit}").Output()
	if err != nil {
		return fmt.Errorf("resolve catalog revision: %w", err)
	}
	lock := manifest{Revision: strings.TrimSpace(string(rev)), Files: map[string]fileDigest{}}
	content := make(map[string][]byte)
	for _, name := range catalogs {
		raw, errRead := exec.Command("git", "-C", source, "cat-file", "blob", lock.Revision+":"+name).Output()
		if errRead != nil {
			return fmt.Errorf("read %s: %w", name, errRead)
		}
		bundled, errFilter := prepare(name, raw)
		if errFilter != nil {
			return fmt.Errorf("%s: %w", name, errFilter)
		}
		content[name] = bundled
		lock.Files[name] = fileDigest{digest(raw), digest(bundled)}
	}
	encoded, errJSON := json.MarshalIndent(lock, "", "  ")
	if errJSON != nil {
		return errJSON
	}
	content["catalog.lock.json"] = append(encoded, '\n')
	// Publish the lock last so that an interrupted sync is detected.
	for _, name := range append(slices.Clone(catalogs), "catalog.lock.json") {
		path := filepath.Join(dir, name)
		data := content[name]
		if check {
			existing, errRead := os.ReadFile(path)
			if errRead != nil {
				return errRead
			}
			if !bytes.Equal(existing, data) {
				return fmt.Errorf("%s differs from upstream revision %s; review and sync the catalogs", name, lock.Revision)
			}
			continue
		}
		if errWrite := os.WriteFile(path, data, 0644); errWrite != nil {
			return errWrite
		}
	}
	fmt.Printf("catalog revision %s matches bundled files\n", lock.Revision)
	return nil
}

func prepare(name string, raw []byte) ([]byte, error) {
	var groups map[string][]json.RawMessage
	if !json.Valid(raw) || len(raw) > 8<<20 {
		return nil, errors.New("invalid or oversized catalog")
	}
	if name != "models.json" {
		var root map[string]json.RawMessage
		if err := json.Unmarshal(raw, &root); err != nil {
			return nil, err
		}
		key := "models"
		if name == "devin_models.json" {
			key = "devin"
		}
		var entries []json.RawMessage
		if err := json.Unmarshal(root[key], &entries); err != nil || len(entries) == 0 {
			return nil, fmt.Errorf("missing %s", key)
		}
		return raw, nil
	}
	if err := json.Unmarshal(raw, &groups); err != nil {
		return nil, err
	}
	// The retired CLI integration and model-controlled request headers are
	// intentionally excluded. Preserve all other fields, including unknown ones.
	result, err := sjson.DeleteBytes(raw, "gemini-cli")
	if err != nil {
		return nil, err
	}
	for _, key := range []string{"codex-free", "codex-plus", "codex-team", "codex-pro"} {
		if len(groups[key]) == 0 {
			return nil, fmt.Errorf("missing %s", key)
		}
		for i, item := range groups[key] {
			var entry struct {
				Config map[string]json.RawMessage `json:"config"`
			}
			if errDecode := json.Unmarshal(item, &entry); errDecode != nil {
				return nil, errDecode
			}
			if _, ok := entry.Config["override_header"]; !ok {
				continue
			}
			path := fmt.Sprintf("%s.%d.config", key, i)
			if len(entry.Config) > 1 {
				path += ".override_header"
			}
			result, err = sjson.DeleteBytes(result, path)
			if err != nil {
				return nil, err
			}
		}
	}
	var out bytes.Buffer
	if errIndent := json.Indent(&out, bytes.TrimSpace(result), "", "  "); errIndent != nil {
		return nil, errIndent
	}
	out.WriteByte('\n')
	return out.Bytes(), nil
}
