package store

import (
	"sync"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

func TestGitStoreConcurrentLoginBinding(t *testing.T) {
	store := &GitTokenStore{}
	roots := []string{t.TempDir(), t.TempDir()}
	var group sync.WaitGroup
	var result [2]error
	for i := range roots {
		group.Go(func() { result[i] = authfileguard.BindMirror(store, roots[i]) })
	}
	group.Wait()
	for i, dir := range roots {
		if (result[i] == nil) != (store.AuthDir() == dir) {
			t.Fatal("concurrent login changed a bound mirror")
		}
	}
	if err := authfileguard.BindMirror(store, ""); err != nil || store.AuthDir() == "" {
		t.Fatal("empty request lost an existing binding")
	}
	if err := authfileguard.BindMirror(store, store.AuthDir()); err != nil {
		t.Fatal(err)
	}
}
