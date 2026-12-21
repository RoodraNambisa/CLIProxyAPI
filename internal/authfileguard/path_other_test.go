//go:build !windows

package authfileguard

import (
	"os"
	"path/filepath"
	"testing"
)

func TestNormalizePathKeyResolvesSymlinkRootAliasForMissingFile(t *testing.T) {
	realRoot := t.TempDir()
	aliasRoot := filepath.Join(t.TempDir(), "auths")
	if errSymlink := os.Symlink(realRoot, aliasRoot); errSymlink != nil {
		t.Skipf("symlink is unavailable: %v", errSymlink)
	}

	realPath := filepath.Join(realRoot, "missing", "auth.json")
	aliasPath := filepath.Join(aliasRoot, "missing", "auth.json")
	if realKey, aliasKey := PathIdentity(realPath), PathIdentity(aliasPath); realKey != aliasKey {
		t.Fatalf("symlink root alias keys differ: real=%q alias=%q", realKey, aliasKey)
	}

	ClearRetired(realPath)
	t.Cleanup(func() {
		ClearRetired(realPath)
		ClearRetired(aliasPath)
	})
	MarkRetired(aliasPath)
	if !IsRetired(realPath) {
		t.Fatal("retired marker was not shared across the symlink root alias")
	}
}

func TestRetiredMarkerSurvivesSymlinkRedirectAndClearsSavedGeneration(t *testing.T) {
	realRootA := t.TempDir()
	realRootB := t.TempDir()
	aliasRoot := filepath.Join(t.TempDir(), "auths")
	if errSymlink := os.Symlink(realRootA, aliasRoot); errSymlink != nil {
		t.Skipf("symlink is unavailable: %v", errSymlink)
	}
	aliasPath := filepath.Join(aliasRoot, "auth.json")
	realPathA := filepath.Join(realRootA, "auth.json")
	realPathB := filepath.Join(realRootB, "auth.json")
	t.Cleanup(func() {
		ClearRetired(aliasPath)
		ClearRetired(realPathA)
		ClearRetired(realPathB)
	})

	MarkRetired(aliasPath)
	initialSnapshot := CaptureRetired(aliasPath)
	if !IsRetired(realPathA) {
		t.Fatal("initial resolved entity is not retired")
	}
	if errRemove := os.Remove(aliasRoot); errRemove != nil {
		t.Fatalf("remove symlink alias: %v", errRemove)
	}
	if errSymlink := os.Symlink(realRootB, aliasRoot); errSymlink != nil {
		t.Fatalf("redirect symlink alias: %v", errSymlink)
	}
	if !IsRetired(aliasPath) {
		t.Fatal("redirected lexical path bypassed the retired marker")
	}

	MarkRetired(aliasPath)
	if !IsRetired(realPathB) {
		t.Fatal("redirected entity was not added to the retired generation")
	}
	ClearRetiredSnapshot(initialSnapshot)
	for _, path := range []string{aliasPath, realPathA, realPathB} {
		if !IsRetired(path) {
			t.Fatalf("clearing the pre-redirect snapshot released %q", path)
		}
	}
	ClearRetired(aliasPath)
	for _, path := range []string{aliasPath, realPathA, realPathB} {
		if IsRetired(path) {
			t.Fatalf("ClearRetired(%q) left a saved key retired", aliasPath)
		}
	}
}
