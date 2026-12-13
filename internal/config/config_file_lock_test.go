//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris || windows

package config

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

// A separate process is essential: a Go mutex or process-scoped lock alone
// cannot protect independent services editing the same mounted file.
func TestConfigFileProcessLock(t *testing.T) {
	const fixture = "CPA_CONFIG_LOCK_TEST_FILE"
	source := append([]byte("request-retry: 1\n---\nnotes: |\r\n"), bytes.Repeat([]byte("  archived text\r\n"), 5000)...)
	winner := bytes.Replace(source, []byte("retry: 1"), []byte("retry: 2"), 1)
	if path := os.Getenv(fixture); path != "" {
		file, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err = lockConfigDescriptor(file, true); err != nil {
			t.Fatal(err)
		}
		fmt.Println("locked")
		var signal [1]byte
		if _, err = io.ReadFull(os.Stdin, signal[:]); err != nil {
			t.Fatal(err)
		}
		if err = file.Close(); err != nil {
			t.Fatal(err)
		}
		if err = WriteConfigFileFromSnapshot(path, source, winner); err != nil {
			t.Fatal(err)
		}
		return
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "settings.yaml")
	if err := os.WriteFile(path, source, 0600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(dir, "alias.yaml")
	if err := os.Link(path, alias); err != nil {
		alias = path
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestConfigFileProcessLock$")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), fixture+"="+path)
	cmd.Stderr = os.Stderr
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = input.Close()
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	lines := bufio.NewScanner(output)
	if !lines.Scan() || lines.Text() != "locked" {
		t.Fatal("child did not acquire file lock")
	}
	start := time.Now()
	if _, err = ReadConfigFile(alias); !errors.Is(err, ErrConfigFileBusy) {
		t.Fatalf("snapshot did not respect peer lock: %v", err)
	}
	if _, err = FileSourceETag(path); !errors.Is(err, ErrConfigFileBusy) {
		t.Fatalf("version read did not respect peer lock: %v", err)
	}
	if err = WriteConfigFileFromSnapshot(alias, source, []byte("debug: true\n")); !errors.Is(err, ErrConfigFileBusy) {
		t.Fatalf("write did not respect peer lock: %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("file contention blocked the caller too long")
	}
	if _, err = input.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	for lines.Scan() {
		t.Log(lines.Text())
	}
	if err = cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if err = WriteConfigFileFromSnapshot(alias, source, []byte("debug: false\n")); !errors.Is(err, ErrConfigSourceChanged) {
		t.Fatalf("accepted stale source after peer commit: %v", err)
	}
	if got, err := ReadConfigFile(path); err != nil || !bytes.Equal(got, winner) {
		t.Fatal("lost the peer's multi-document update")
	}
}

func TestConfigFileSavePreservesInodeAndPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires POSIX permissions and symlinks")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "mounted.yaml")
	alias := filepath.Join(dir, "service.yaml")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(path, alias); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(dir, 0700) }()
	source, err := ReadConfigFile(alias)
	if err != nil || source == nil || len(source) != 0 {
		t.Fatal("empty file confused with missing file")
	}
	if err = WriteConfigFileFromSnapshot(alias, nil, []byte("debug: false\n")); !errors.Is(err, ErrConfigSourceChanged) {
		t.Fatalf("exclusive create replaced an existing symlink: %v", err)
	}
	if err = WriteConfigFileFromSnapshot(alias, source, []byte("debug: true\n")); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(alias)
	if err != nil || !os.SameFile(before, after) || before.Mode() != after.Mode() {
		t.Fatal("file identity or permissions changed")
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 2 {
		t.Fatal("unexpected side files")
	}
	if err = os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	if _, err = ReadConfigFile(path); err != nil {
		t.Fatal(err)
	}
	if err = WriteConfigFileFromSnapshot(path, []byte("debug: true\n"), []byte("debug: false\n")); err != nil && !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	} else if err == nil && os.Geteuid() != 0 {
		t.Fatal("unexpected write to read-only file")
	}
}
