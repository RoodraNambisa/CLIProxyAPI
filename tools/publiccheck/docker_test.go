package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The build context starts closed. Check literal inputs against the server
// dependency graph so a new embed cannot require admitting a whole directory.
func TestServerDockerInputs(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(root, ".dockerignore"))
	if err != nil {
		t.Fatal(err)
	}
	required := map[string]bool{
		"go.mod": true, "go.sum": true,
		"cmd/server/*.go": true, "internal/**/*.go": true, "sdk/**/*.go": true,
		"config.example.yaml": true, "docker-entrypoint.sh": true,
	}
	for _, name := range []string{"LICENSE", "LICENSE.quickjs-ng", "LICENSE.wazero", "NOTICE.wazero", "SOURCE.md"} {
		required["third_party/fastschema-qjs/"+name] = true
	}
	// Use the release target even when the host uses a different OS or cgo.
	const inputs = "{{if and .Module .Module.Main}}{{range .EmbedFiles}}{{$.Dir}}/{{.}}{{\"\\n\"}}{{end}}{{end}}"
	cmd := exec.CommandContext(t.Context(), "go", "list", "-mod=readonly", "-deps", "-f", inputs, "./cmd/server")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOOS=linux", "CGO_ENABLED=0", "GOWORK=off")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	paths, err := cmd.Output()
	if err != nil {
		t.Fatalf("list server inputs: %v, %s", err, stderr.Bytes())
	}
	for _, path := range strings.Split(string(paths), "\n") {
		if path == "" {
			continue
		}
		rel, err := filepath.Rel(root, filepath.FromSlash(path))
		if err != nil || !filepath.IsLocal(rel) {
			t.Fatal("embedded file outside project")
		}
		required[filepath.ToSlash(rel)] = true
	}
	var rules []string
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line != "" && !strings.HasPrefix(line, "#") {
			rules = append(rules, line)
		}
	}
	if len(rules) < 4 || rules[0] != "**" || strings.Join(rules[len(rules)-3:], " ") != "**/.* **/*_test.go **/testdata" {
		t.Fatal("exclude all paths by default and always omit local metadata and test inputs")
	}
	for _, line := range rules[1 : len(rules)-3] {
		path, include := strings.CutPrefix(line, "!")
		if !include || !required[path] {
			t.Errorf("unexpected or repeated Docker input rule %q", line)
		}
		delete(required, path)
	}
	for path := range required {
		t.Errorf("missing Docker input %q", path)
	}
}
