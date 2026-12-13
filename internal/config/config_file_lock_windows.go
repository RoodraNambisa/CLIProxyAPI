package config

import (
	"os"

	"golang.org/x/sys/windows"
)

// Use a reserved byte beyond the data range so mandatory Windows locks do not
// break ordinary file readers. Closing the private handle releases the lock.
func tryConfigFileLock(file *os.File, write bool) (bool, error) {
	flags := uint32(windows.LOCKFILE_FAIL_IMMEDIATELY)
	if write {
		flags |= windows.LOCKFILE_EXCLUSIVE_LOCK
	}
	region := &windows.Overlapped{OffsetHigh: 0x7fffffff}
	err := windows.LockFileEx(windows.Handle(file.Fd()), flags, 0, 1, 0, region)
	switch err {
	case windows.ERROR_LOCK_VIOLATION:
		return false, nil
	case windows.ERROR_NOT_SUPPORTED, windows.ERROR_INVALID_FUNCTION:
		return true, nil
	default:
		return err == nil, err
	}
}
