package authfileguard

import (
	"errors"
	"path/filepath"
)

// checkMirror protects a long-lived store from changes to the caller's
// configured directory. An unspecified directory inherits the existing root.
func checkMirror(bound, requested string) error {
	if bound == "" || requested == "" {
		return nil
	}
	a, errA := filepath.Abs(bound)
	b, errB := filepath.Abs(requested)
	if errA != nil || errB != nil || a != b {
		return errors.New("cliproxy: registered credential mirror belongs to another directory")
	}
	return nil
}

// BindMirror scopes a non-file store. Stores that support concurrent first
// binding perform the comparison under their own directory lock.
func BindMirror(store any, root string) error {
	if b, ok := store.(interface{ WithDirectoryBinding(func() error) error }); ok {
		return b.WithDirectoryBinding(func() error { return bindDirectory(store, root) })
	}
	return bindDirectory(store, root)
}

func bindDirectory(store any, root string) error {
	if mirror, ok := store.(interface{ AuthDir() string }); ok {
		if active := mirror.AuthDir(); active != "" {
			return checkMirror(active, root)
		}
	}
	if setter, ok := store.(interface{ SetBaseDir(string) }); ok {
		setter.SetBaseDir(root)
	}
	return nil
}
