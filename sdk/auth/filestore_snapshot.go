package auth

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"runtime"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/sirupsen/logrus"
)

// FileInfo alone cannot distinguish a new file that reuses the previous inode.
// Keep the original read handle alive until the last identity comparison. Only
// the owner releases it; validation and exchange borrow the snapshot.
type fileTokenSnapshot struct {
	data   []byte
	mode   fs.FileMode
	info   fs.FileInfo
	exists bool
	pin    *os.File
}

func (s *fileTokenSnapshot) close() error {
	if s == nil || s.pin == nil {
		return nil
	}
	file := s.pin
	s.pin = nil
	if errClose := file.Close(); errClose != nil {
		return fmt.Errorf("close auth file: %w", errClose)
	}
	return nil
}

func (s *fileTokenSnapshot) release() {
	if errClose := s.close(); errClose != nil {
		logrus.WithError(errClose).Error("auth filestore: close auth file failed")
	}
}

// readFileTokenSnapshot is for immediate reads, including the current side
// of a comparison. It never transfers an open file to its caller.
func readFileTokenSnapshot(root *os.Root, leaf string) (fileTokenSnapshot, error) {
	snapshot, errRead := captureFileTokenSnapshot(root, leaf)
	if errRead != nil {
		return fileTokenSnapshot{}, errRead
	}
	errClose := snapshot.close()
	return snapshot, errClose
}

// captureFileTokenSnapshot requires a stable parent. The caller must defer
// release on the returned snapshot, including on early validation failures.
func captureFileTokenSnapshot(root *os.Root, leaf string) (snapshot fileTokenSnapshot, err error) {
	before, errBefore := root.Lstat(leaf)
	if errBefore != nil {
		return fileTokenSnapshot{}, errBefore
	}
	if errValidate := validateFileAuthSnapshotInfo(before); errValidate != nil {
		return fileTokenSnapshot{}, errValidate
	}
	file, errOpen := openFileTokenSnapshotFile(root, leaf)
	if errOpen != nil {
		return fileTokenSnapshot{}, errOpen
	}
	defer func() {
		if snapshot.pin == nil {
			if errClose := file.Close(); errClose != nil {
				err = errors.Join(err, fmt.Errorf("close auth file: %w", errClose))
			}
		}
	}()
	opened, errOpened := file.Stat()
	after, errAfter := root.Lstat(leaf)
	if errOpened != nil || errAfter != nil {
		return fileTokenSnapshot{}, errors.Join(errOpened, errAfter)
	}
	if errValidate := validateFileAuthSnapshotInfo(opened); errValidate != nil {
		return fileTokenSnapshot{}, errValidate
	}
	if errValidate := validateFileAuthSnapshotInfo(after); errValidate != nil {
		return fileTokenSnapshot{}, errValidate
	}
	if !os.SameFile(before, opened) || !os.SameFile(after, opened) {
		return fileTokenSnapshot{}, errors.New("auth filestore: auth path changed while opening")
	}
	data, errRead := io.ReadAll(file)
	if errRead != nil {
		return fileTokenSnapshot{}, errRead
	}
	opened, errOpened = authfileguard.HardenChatGPTWebCredentialFile(file, opened, data)
	if errOpened != nil {
		return fileTokenSnapshot{}, errOpened
	}
	snapshot = fileTokenSnapshot{data: data, mode: opened.Mode().Perm(), info: opened, exists: true}
	// A regular Windows handle can deny the rename used for replacement.
	if runtime.GOOS != "windows" {
		snapshot.pin = file
	}
	return snapshot, nil
}

func validateFileAuthSnapshotInfo(info fs.FileInfo) error {
	if info == nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return errors.New("auth filestore: auth path is not a regular file")
	}
	return nil
}

// openFileAuthSnapshot accepts a nested path. The caller owns the leaf
// until release, independently of the checked parent directory.
func openFileAuthSnapshot(root *os.Root, relativePath string) (*fileTokenSnapshot, error) {
	parentRoot, leaf, closeParent, errParent := openFileTokenParent(root, relativePath)
	if errParent != nil {
		return nil, errParent
	}
	defer closeParent()
	snapshot, errRead := captureFileTokenSnapshot(parentRoot, leaf)
	if errRead != nil {
		return nil, errRead
	}
	return &snapshot, nil
}

// captureFileAuthSnapshot reads a nested path once, without transferring
// an open handle. Use openFileAuthSnapshot for a later identity comparison.
func captureFileAuthSnapshot(root *os.Root, relativePath string) (*fileTokenSnapshot, error) {
	snapshot, errOpen := openFileAuthSnapshot(root, relativePath)
	if errOpen != nil {
		return nil, errOpen
	}
	errClose := snapshot.close()
	return snapshot, errClose
}
