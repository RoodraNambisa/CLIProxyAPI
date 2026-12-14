//go:build !unix && !windows

package logging

import "os"

const logOpenFlags = 0

func logFileIdentity(os.FileInfo) (logIdentity, bool) {
	// The reader also checks the opened handle and a cursor content anchor.
	return logIdentity{}, true
}
