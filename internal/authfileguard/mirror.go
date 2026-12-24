package authfileguard

import (
	"errors"
	"path/filepath"
)

// CheckMirror protects a long-lived store from changes to the caller's
// configured directory. An unspecified directory inherits the existing root.
func CheckMirror(bound, requested string) error {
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
	if b, ok := store.(interface{ BindAuthDirectory(string) error }); ok {
		return b.BindAuthDirectory(root)
	}
	if mirror, ok := store.(interface{ AuthDir() string }); ok {
		if active := mirror.AuthDir(); active != "" {
			return CheckMirror(active, root)
		}
	}
	if setter, ok := store.(interface{ SetBaseDir(string) }); ok {
		setter.SetBaseDir(root)
	}
	return nil
}
