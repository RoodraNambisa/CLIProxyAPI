// Command publiccheck checks the Git index and outgoing changes.
// It reads Git objects, never untracked notes or the raw working directory.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path"
	"regexp"
	"strings"
)

type repository string

func (r repository) git(args ...string) ([]byte, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = string(r)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %s: %w", args[0], err)
	}
	return out, nil
}

type index struct {
	files map[string]string
	paths map[string]bool
}

func (r repository) staged() (index, error) {
	entries, err := r.git("ls-files", "--stage", "-z")
	if err != nil {
		return index{}, err
	}
	ix := index{files: map[string]string{}, paths: map[string]bool{".": true}}
	for _, entry := range bytes.Split(entries, []byte{0}) {
		if len(entry) == 0 {
			continue
		}
		metadata, name, ok := strings.Cut(string(entry), "\t")
		parts := strings.Fields(metadata)
		if !ok || len(parts) != 3 || parts[2] != "0" {
			return index{}, errors.New("unresolved index entry")
		}
		if runtimeFile(name) || sensitive(name) {
			return index{}, errors.New("review staged filenames for local data or sensitive information (name withheld)")
		}
		if strings.HasPrefix(parts[0], "100") && markdown(name) {
			ix.files[name] = parts[1]
		}
		for item := name; !ix.paths[item]; item = path.Dir(item) {
			ix.paths[item] = true
		}
	}
	if ix.files["AGENTS.md"] == "" {
		return index{}, errors.New("missing root AGENTS.md")
	}
	return ix, nil
}

func runtimeFile(name string) bool {
	root, _, nested := strings.Cut(name, "/")
	if nested && strings.HasPrefix(root, ".") && root != ".github" && name != ".vscode/extensions.json" {
		return true
	}
	base := strings.ToLower(path.Base(name))
	if name == "config.yaml" || base == ".env" || strings.HasPrefix(base, ".env.") && base != ".env.example" {
		return true
	}
	if root == "auths" || root == "logs" {
		return name != root+"/.gitkeep"
	}
	switch strings.ToLower(path.Ext(name)) {
	case ".har", ".p12", ".pfx", ".key", ".pem", ".log":
		return true
	}
	return false
}

// High confidence markers only. This complements, not replaces, a secret
// scanner and a human review of source, binaries, screenshots and examples.
var sensitiveText = regexp.MustCompile(`(?i)(?:/(?:Users/[^/\s]+/|var/folders/)|[a-z]:\\Users\\[^\\\s]+\\|-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----|(?:gh[pousr]_|github_pat_|sk-(?:proj-)?)[a-zA-Z0-9_-]{28,}|https?://[^\s/@:]+:[^\s/@]+@)`)

func sensitive(s string) bool {
	if sensitiveText.MatchString(s) {
		return true
	}
	if !strings.Contains(s, "%") {
		return false
	}
	// Decode one escape at a time. A literal percentage elsewhere in the
	// document must not mask a percent-encoded workstation path or credential.
	return sensitiveText.MatchString(escapedByte.ReplaceAllStringFunc(s, func(part string) string {
		b, _ := url.PathUnescape(part)
		return b
	}))
}

var escapedByte = regexp.MustCompile("%[0-9a-fA-F]{2}")

var inlineLink = regexp.MustCompile(`\[[^]\n]*\]\(([^)\s]+)`)

func (ix index) validLink(doc, raw string) bool {
	target, err := url.Parse(raw)
	if err != nil {
		return false
	}
	if target.Scheme != "" {
		return target.Scheme == "https" || target.Scheme == "http" || target.Scheme == "mailto"
	}
	if target.Host != "" || strings.HasPrefix(target.Path, "/") {
		return false
	}
	if target.Path == "" {
		return true
	}
	return ix.paths[path.Join(path.Dir(doc), target.Path)]
}

func (ix index) checkDoc(name, doc string) error {
	fence := ""
	for n, line := range strings.Split(doc, "\n") {
		text := strings.TrimSpace(line)
		if sensitive(line) {
			return fmt.Errorf("%q:%d: sensitive example (content withheld)", name, n+1)
		}
		if fence != "" {
			if strings.HasPrefix(text, fence) {
				fence = ""
			}
			continue
		}
		if strings.HasPrefix(text, "```") || strings.HasPrefix(text, "~~~") {
			fence = text[:3]
			continue
		}
		for _, match := range inlineLink.FindAllStringSubmatch(line, -1) {
			if !ix.validLink(name, match[1]) {
				return fmt.Errorf("%q:%d: broken or nonportable link (target withheld)", name, n+1)
			}
		}
	}
	return nil
}

func (r repository) messages(base string) (int, error) {
	args := []string{"log", "--no-show-signature", "--format=%B", "-z"}
	if base != "" {
		id, err := r.git("rev-parse", "--verify", "--end-of-options", base+"^{commit}")
		if err != nil {
			return 0, err
		}
		revisions := strings.TrimSpace(string(id)) + "..HEAD"
		if err = r.history(revisions); err != nil {
			return 0, err
		}
		args = append(args, revisions)
	} else {
		args = append(args, "-1", "HEAD")
	}
	raw, err := r.git(append(args, "--")...)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, m := range bytes.Split(raw, []byte{0}) {
		if len(m) == 0 {
			continue
		}
		count++
		if sensitive(string(m)) {
			return 0, fmt.Errorf("review outgoing commit message %d (newest first, content withheld)", count)
		}
	}
	return count, nil
}

func (r repository) check(base string, out io.Writer) error {
	ix, err := r.staged()
	if err != nil {
		return err
	}
	for name, hash := range ix.files {
		blob, err := r.git("cat-file", "blob", hash)
		if err != nil {
			return err
		}
		if err = ix.checkDoc(name, string(blob)); err != nil {
			return err
		}
	}
	count, err := r.messages(base)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Public files checked: %d Markdown files and %d commit messages\n", len(ix.files), count)
	return nil
}

func main() {
	root := flag.String("repo", ".", "repository checkout")
	base := flag.String("base", "", "check introduced paths, Markdown revisions and messages since this ref (default latest message)")
	flag.Parse()
	if err := repository(*root).check(*base, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
