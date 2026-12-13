//go:build !aix && !darwin && !dragonfly && !freebsd && !illumos && !linux && !netbsd && !openbsd && !solaris

package management

import "os"

func openServerIdentityFile(root *os.Root) (*os.File, error) {
	return root.Open(serverIdentityFile)
}
