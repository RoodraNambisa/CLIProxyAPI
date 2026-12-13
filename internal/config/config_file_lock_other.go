//go:build !aix && !darwin && !dragonfly && !freebsd && !illumos && !linux && !netbsd && !openbsd && !solaris && !windows

package config

import "os"

// Keep the in-process lock and source checks on platforms without flock.
func tryConfigFileLock(*os.File, bool) (bool, error) {
	return true, nil
}
