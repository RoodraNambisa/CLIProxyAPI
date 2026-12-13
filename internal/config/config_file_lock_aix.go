package config

import (
	"os"

	"golang.org/x/sys/unix"
)

// AIX record locks are process-scoped. The local mutex serializes writers
// with all configuration reads before opening a descriptor.
func tryConfigFileLock(file *os.File, write bool) (bool, error) {
	kind := int16(unix.F_RDLCK)
	if write {
		kind = unix.F_WRLCK
	}
	err := unix.FcntlFlock(file.Fd(), unix.F_SETLK, &unix.Flock_t{Type: kind})
	if err == unix.EAGAIN || err == unix.EACCES || err == unix.EINTR {
		return false, nil
	}
	if err == unix.ENOSYS || err == unix.ENOTSUP {
		return true, nil
	}
	return err == nil, err
}
