package misc

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCopyConfigTemplateCreatesOnlyOnce(t *testing.T) {
	root := t.TempDir()
	src := filepath.Join(root, "example.yaml")
	dst := filepath.Join(root, "live", "config.yaml")
	template := []byte("debug: false\r\n--- # archive\r\n  # untouched\r\nkey: 0")
	if err := os.WriteFile(src, template, 0600); err != nil {
		t.Fatal(err)
	}
	if err := CopyConfigTemplate(src, dst); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(dst); err != nil || !bytes.Equal(got, template) {
		t.Fatal("template was normalized")
	}
	edited := append(bytes.Clone(template), []byte("\r\n---\nnew: 1\n")...)
	if err := os.WriteFile(dst, edited, 0600); err != nil {
		t.Fatal(err)
	}
	if err := CopyConfigTemplate(src, dst); !errors.Is(err, os.ErrExist) {
		t.Fatal("concurrent configuration replaced")
	}
	if got, err := os.ReadFile(dst); err != nil || !bytes.Equal(got, edited) {
		t.Fatal("template overwrite lost a document")
	}
}
