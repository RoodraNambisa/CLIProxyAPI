package usage

import "github.com/router-for-me/CLIProxyAPI/v6/internal/pathlock"

// Stores in one process can be configured with the same on-disk files. Hold
// those paths as a group, including both migration and pending sidecars. The
// shared directory contains only live locks, never statistics or file contents.
var snapshotPaths pathlock.Set

func lockSnapshotFiles(path string) func() {
	return snapshotPaths.Lock(path, PendingStatisticsFilePath(path), legacyStatisticsFilePath(path))
}

// Always take the store before its file paths, and never call this while
// holding the row lock. A store reconfigured to use a different file still
// has just one history generation, checkpoint and pending receipt.
func (s *RequestStatistics) lockSnapshot(path string) func() {
	if s != nil {
		s.snapshotMu.Lock()
	}
	release := lockSnapshotFiles(path)
	return func() {
		release()
		if s != nil {
			s.snapshotMu.Unlock()
		}
	}
}
