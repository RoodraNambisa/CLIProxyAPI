//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris

package authfileguard

import (
	"os"

	"golang.org/x/sys/unix"
)

// OpenSnapshotFile opens a snapshot relative to its owning directory.
// Callers must check the entry and opened file are the same regular file.
func OpenSnapshotFile(root *os.Root, name string) (*os.File, error) {
	return root.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
}
