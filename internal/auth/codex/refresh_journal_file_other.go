//go:build !aix && !darwin && !dragonfly && !freebsd && !illumos && !linux && !netbsd && !openbsd && !solaris

package codex

import (
	"errors"
	"os"
)

func openRefreshReceipt(root *os.Root) (*os.File, error) {
	return root.Open("receipt")
}

func definiteRefreshMkdirFailure(err error) bool {
	return errors.Is(err, os.ErrPermission) || errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrInvalid)
}
