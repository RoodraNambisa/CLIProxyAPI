package main

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
)

// Inspect every introduced path and Markdown revision, including a file that
// was deleted again before HEAD. Raw metadata keeps filenames unambiguous and
// avoids loading patches, unrelated source blobs or removed historical text.
func (r repository) history(revisions string) error {
	data, err := r.git("log", "--raw", "--format=%H", "--no-abbrev", "--no-show-signature",
		"--no-renames", "--no-ext-diff", "--diff-merges=first-parent", "--diff-filter=ACMRT", "-z", revisions, "--")
	if err != nil {
		return err
	}
	seen := make(map[string]bool)
	var commit string
	for len(data) > 0 {
		header, rest, found := bytes.Cut(data, []byte{0})
		if !found {
			return errors.New("incomplete revision metadata")
		}
		data = rest
		line := strings.TrimSpace(string(header))
		if line == "" {
			continue
		}
		if !strings.HasPrefix(line, ":") {
			commit = line
			continue
		}
		fields := strings.Fields(line)
		path, rest, found := bytes.Cut(data, []byte{0})
		if !found || len(path) == 0 || len(fields) != 5 || commit == "" {
			return errors.New("invalid revision metadata")
		}
		data = rest
		name := string(path)
		if runtimeFile(name) || sensitive(name) {
			return fmt.Errorf("review filenames in commit %.12s (name withheld)", commit)
		}
		oid := fields[3]
		if !strings.HasPrefix(fields[1], "100") || !markdown(name) || seen[oid] {
			continue
		}
		seen[oid] = true
		content, err := r.git("cat-file", "blob", oid)
		if err != nil {
			return err
		}
		if sensitive(string(content)) {
			return fmt.Errorf("review documentation in commit %.12s (content withheld)", commit)
		}
	}
	return nil
}

func markdown(name string) bool {
	return strings.HasSuffix(strings.ToLower(name), ".md")
}
