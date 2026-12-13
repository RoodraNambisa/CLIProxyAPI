//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris

package codex

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func openRefreshReceipt(root *os.Root) (*os.File, error) {
	return root.OpenFile("receipt", os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
}

func definiteRefreshMkdirFailure(err error) bool {
	return errors.Is(err, os.ErrPermission) || errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrInvalid) ||
		errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EROFS) || errors.Is(err, unix.ENOTDIR) ||
		errors.Is(err, unix.ENAMETOOLONG) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT)
}
