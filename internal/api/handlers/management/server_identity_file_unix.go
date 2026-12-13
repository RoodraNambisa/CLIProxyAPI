//go:build aix || darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || solaris

package management

import (
	"os"

	"golang.org/x/sys/unix"
)

func openServerIdentityFile(root *os.Root) (*os.File, error) {
	return root.OpenFile(serverIdentityFile, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
}
