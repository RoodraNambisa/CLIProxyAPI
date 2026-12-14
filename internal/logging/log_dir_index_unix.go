//go:build unix

package logging

import (
	"os"
	"syscall"
)

const logOpenFlags = syscall.O_NONBLOCK | syscall.O_NOFOLLOW

func logFileIdentity(info os.FileInfo) (logIdentity, bool) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Nlink != 1 {
		return logIdentity{}, false
	}
	return logIdentity{uint64(stat.Dev), uint64(stat.Ino)}, true
}
