package logging

import (
	"os"
	"syscall"
)

const logOpenFlags = 0

func logFileIdentity(info os.FileInfo) (logIdentity, bool) {
	stat, ok := info.Sys().(*syscall.Win32FileAttributeData)
	if !ok || stat.FileAttributes&syscall.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return logIdentity{}, false
	}
	return logIdentity{uint64(stat.CreationTime.HighDateTime), uint64(stat.CreationTime.LowDateTime)}, true
}
