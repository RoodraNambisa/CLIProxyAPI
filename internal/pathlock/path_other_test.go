//go:build !windows

package pathlock

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

var pathLocks Set

func TestLockSerializesLexicalAndResolvedPathKeys(t *testing.T) {
	realRoot := t.TempDir()
	aliasRoot := filepath.Join(t.TempDir(), "auths")
	if errSymlink := os.Symlink(realRoot, aliasRoot); errSymlink != nil {
		t.Skipf("symlink is unavailable: %v", errSymlink)
	}
	aliasPath := filepath.Join(aliasRoot, "auth.json")
	realPath := filepath.Join(realRoot, "auth.json")

	unlockAlias := pathLocks.Lock(aliasPath)
	acquired := make(chan func(), 1)
	go func() {
		acquired <- pathLocks.Lock(realPath)
	}()
	select {
	case unlockReal := <-acquired:
		unlockReal()
		unlockAlias()
		t.Fatal("resolved path lock did not wait for the symlink alias lock")
	case <-time.After(100 * time.Millisecond):
	}
	unlockAlias()
	select {
	case unlockReal := <-acquired:
		unlockReal()
	case <-time.After(5 * time.Second):
		t.Fatal("resolved path lock remained blocked after alias unlock")
	}
}

func TestSiblingLockKeysMatchSeparatePaths(t *testing.T) {
	dir := t.TempDir()
	parent := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(dir, parent); err != nil {
		t.Skip(err)
	}
	target := filepath.Join(t.TempDir(), "data")
	if err := os.WriteFile(target, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, "linked")); err != nil {
		t.Skip(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "regular"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	keys := []string{}
	want := map[string]bool{}
	for _, name := range []string{"regular", "linked", "missing", "missing/subpath"} {
		path := pathLexicalKey(filepath.Join(parent, name))
		keys = append(keys, path)
		for _, k := range lockKeys([]string{path}) {
			want[k] = true
		}
	}
	for _, k := range lockKeys(keys) {
		if !want[k] {
			t.Fatalf("unexpected key %q", k)
		}
		delete(want, k)
	}
	if len(want) != 0 {
		t.Fatalf("missing aliases: %v", want)
	}
}

func TestLockRevalidatesRedirectedSymlinkAfterWaiting(t *testing.T) {
	tests := []struct {
		name              string
		realRootAName     string
		aliasRootName     string
		realRootBName     string
		entityBeforeAlias bool
	}{
		{
			name:              "entity_key_before_lexical_key",
			realRootAName:     "z-real-a",
			aliasRootName:     "m-alias",
			realRootBName:     "a-real-b",
			entityBeforeAlias: true,
		},
		{
			name:              "lexical_key_before_entity_key",
			realRootAName:     "a-real-a",
			aliasRootName:     "m-alias",
			realRootBName:     "z-real-b",
			entityBeforeAlias: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root, errEval := filepath.EvalSymlinks(t.TempDir())
			if errEval != nil {
				t.Fatalf("resolve temporary root: %v", errEval)
			}
			realRootA := filepath.Join(root, test.realRootAName)
			realRootB := filepath.Join(root, test.realRootBName)
			aliasRoot := filepath.Join(root, test.aliasRootName)
			if errMkdir := os.Mkdir(realRootA, 0o755); errMkdir != nil {
				t.Fatalf("create real root A: %v", errMkdir)
			}
			if errMkdir := os.Mkdir(realRootB, 0o755); errMkdir != nil {
				t.Fatalf("create real root B: %v", errMkdir)
			}
			if errSymlink := os.Symlink(realRootA, aliasRoot); errSymlink != nil {
				t.Skipf("symlink is unavailable: %v", errSymlink)
			}

			aliasPath := filepath.Join(aliasRoot, "auth.json")
			realPathB := filepath.Join(realRootB, "auth.json")
			lexicalKey := pathLexicalKey(aliasPath)
			if runtime.GOOS == "darwin" {
				lexicalKey = strings.ToLower(lexicalKey)
			}
			entityBKey := lockKeys([]string{pathLexicalKey(realPathB)})[0]
			if got := entityBKey < lexicalKey; got != test.entityBeforeAlias {
				t.Fatalf("unexpected retry key order: entity=%q lexical=%q", entityBKey, lexicalKey)
			}

			unlockAlias := pathLocks.Lock(aliasPath)
			var unlockB func()
			waiterAcquired := make(chan struct{})
			releaseWaiter := make(chan struct{})
			waiterDone := make(chan struct{})
			go func() {
				unlockWaiter := pathLocks.Lock(aliasPath)
				close(waiterAcquired)
				<-releaseWaiter
				unlockWaiter()
				close(waiterDone)
			}()
			defer func() {
				if unlockAlias != nil {
					unlockAlias()
				}
				if unlockB != nil {
					unlockB()
				}
				close(releaseWaiter)
				select {
				case <-waiterDone:
				case <-time.After(5 * time.Second):
					t.Error("redirected alias lock waiter did not exit")
				}
			}()

			waitForPathLockRefs(t, lockKeys([]string{pathLexicalKey(aliasPath)}), 2, nil)
			if errRemove := os.Remove(aliasRoot); errRemove != nil {
				t.Fatalf("remove symlink alias: %v", errRemove)
			}
			if errSymlink := os.Symlink(realRootB, aliasRoot); errSymlink != nil {
				t.Fatalf("redirect symlink alias: %v", errSymlink)
			}

			unlockB = pathLocks.Lock(realPathB)
			unlockAlias()
			unlockAlias = nil

			waitForPathLockRefs(t, []string{entityBKey}, 2, waiterAcquired)
			select {
			case <-waiterAcquired:
				t.Fatal("redirected alias lock acquired while the new entity was locked directly")
			default:
			}

			unlockB()
			unlockB = nil
			select {
			case <-waiterAcquired:
			case <-time.After(5 * time.Second):
				t.Fatal("redirected alias lock remained blocked after the new entity was unlocked")
			}
		})
	}
}

func waitForPathLockRefs(t *testing.T, keys []string, want int, acquired <-chan struct{}) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ready := true
		pathLocks.mu.Lock()
		for _, key := range keys {
			entry := pathLocks.entries[key]
			if entry == nil || entry.refs < want {
				ready = false
				break
			}
		}
		pathLocks.mu.Unlock()
		if ready {
			return
		}
		if acquired != nil {
			select {
			case <-acquired:
				t.Fatal("lock acquired before registering the expected path keys")
			default:
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("path lock references did not reach %d for %q", want, keys)
		}
		runtime.Gosched()
	}
}
