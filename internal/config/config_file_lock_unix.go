//go:build darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris

package config

import (
	"os"

	"golang.org/x/sys/unix"
)

// Lock the configuration itself. Aliases and single-file mounts then share a
// lock even when no process can create a sibling in the parent directory.
// The kernel releases the lock when this private descriptor is closed.
func tryConfigFileLock(file *os.File, write bool) (bool, error) {
	mode := unix.LOCK_SH
	if write {
		mode = unix.LOCK_EX
	}
	err := unix.Flock(int(file.Fd()), mode|unix.LOCK_NB)
	if err == unix.EWOULDBLOCK || err == unix.EAGAIN || err == unix.EINTR {
		return false, nil
	}
	if err == unix.ENOSYS || err == unix.ENOTSUP || err == unix.EOPNOTSUPP {
		return true, nil
	}
	return err == nil, err
}
