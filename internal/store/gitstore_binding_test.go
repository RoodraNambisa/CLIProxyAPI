package store

import (
	"sync"
	"testing"
)

func TestGitStoreConcurrentLoginBinding(t *testing.T) {
	store := &GitTokenStore{}
	roots := []string{t.TempDir(), t.TempDir()}
	var group sync.WaitGroup
	var result [2]error
	for i := range roots {
		group.Go(func() { result[i] = store.BindAuthDirectory(roots[i]) })
	}
	group.Wait()
	for i, dir := range roots {
		if (result[i] == nil) != (store.AuthDir() == dir) {
			t.Fatal("concurrent login changed a bound mirror")
		}
	}
	if err := store.BindAuthDirectory(""); err != nil || store.AuthDir() == "" {
		t.Fatal("empty request lost an existing binding")
	}
	if err := store.BindAuthDirectory(store.AuthDir()); err != nil {
		t.Fatal(err)
	}
}
