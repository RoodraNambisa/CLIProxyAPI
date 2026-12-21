package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFilesAndMessages(t *testing.T) {
	for _, path := range []string{"logs/request.log", "auths/account.json", "session.har", ".env.local", "config.yaml", ".scratch/log.md", ".notes/record.json", "internal/.env.local", "key.pem"} {
		if !runtimeFile(path) {
			t.Errorf("allowed %q", path)
		}
	}
	for _, path := range []string{".env.example", "docs/AGENTS.md", "AGENTS.md", "src/foo/AGENTS.md", "config.example.yaml", ".github/ISSUE_TEMPLATE/bug_report.md", "auths/.gitkeep"} {
		if runtimeFile(path) {
			t.Errorf("blocked %q", path)
		}
	}
	for _, s := range []string{"https://demo:example@example.com", "ghp_" + strings.Repeat("a", 36), "/Users/" + "example/checkout", "C:" + `\Users\` + "example" + `\checkout`} {
		if !sensitive(s) {
			t.Error("missed a synthetic marker")
		}
	}
	if !sensitive("example 75% complete\n%2FUsers%2Fexample%2Fcheckout") {
		t.Fatal("missed escaped path after a literal percent")
	}
	if sensitive("fix(config): validate an example key") {
		t.Fatal("rejected a normal subject")
	}
}

func TestCheckReadsIndexAndEntireOutgoingMessageRange(t *testing.T) {
	r := repository(t.TempDir())
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	for _, role := range []string{"AUTHOR", "COMMITTER"} {
		t.Setenv("GIT_"+role+"_NAME", "Fixture")
		t.Setenv("GIT_"+role+"_EMAIL", "fixture@example.com")
	}
	git := func(args ...string) string {
		t.Helper()
		out, err := r.git(args...)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(out))
	}
	write := func(path, data string) {
		t.Helper()
		dst := filepath.Join(string(r), path)
		if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	git("init", "-q")
	write("AGENTS.md", "[Guide](docs/guide.md)")
	write("docs/guide.md", "[Parent](../AGENTS.md)\n[Guide](#heading)")
	git("add", "AGENTS.md", "docs/guide.md")
	git("commit", "-qm", "docs: initial")
	base := git("rev-parse", "HEAD")
	write("AGENTS.md", "[Missing](docs/missing.md)")
	write("docs/missing.md", "untracked")
	if err := r.check("", io.Discard); err != nil {
		t.Fatal(err)
	}
	git("add", "AGENTS.md")
	if err := r.check("", io.Discard); err == nil || !strings.Contains(err.Error(), "broken") {
		t.Fatalf("missed untracked link target: %v", err)
	}
	git("add", "docs/missing.md")
	marker := "ghp_" + strings.Repeat("b", 32)
	git("commit", "-qm", "docs: add guide", "-m", marker)
	git("commit", "--allow-empty", "-qm", "docs: follow-up")
	var result bytes.Buffer
	if err := r.check("", &result); err != nil {
		t.Fatal(err)
	}
	if err := r.check(base, &result); err == nil || !strings.Contains(err.Error(), "message") || strings.Contains(err.Error(), marker) || strings.Contains(result.String(), marker) {
		t.Fatalf("expected a redacted finding for an intermediate commit")
	}

	for _, tc := range []struct{ file, content, category string }{
		{"docs/mixed guide.md", "draft " + marker, "documentation"},
		{"docs/double.md", "75% done\n%2FUsers%2Fexample%2Fnotes", "documentation"},
		{".notes/capture.json", "{}", "filenames"},
		{"docs/source.har", "{}", "filenames"},
	} {
		base := git("rev-parse", "HEAD")
		write(tc.file, tc.content)
		git("add", "--", tc.file)
		git("commit", "-qm", "docs: add fixture")
		added := git("rev-parse", "HEAD")
		git("rm", "-q", "--", tc.file)
		git("commit", "-qm", "docs: remove fixture")
		if err := r.check("", io.Discard); err != nil {
			t.Fatal(err)
		}
		err := r.check(base, io.Discard)
		if err == nil || !strings.Contains(err.Error(), tc.category) || !strings.Contains(err.Error(), added[:12]) || strings.Contains(err.Error(), tc.file) || strings.Contains(err.Error(), marker) {
			t.Errorf("expected redacted %s finding for removed fixture", tc.category)
		}
	}
}
