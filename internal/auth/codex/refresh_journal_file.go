package codex

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

const refreshDirectory = ".codex-refresh"

// FileRefreshJournal keeps claims outside credential JSON. Replacing or
// deleting an auth file must not erase its grant history.
type FileRefreshJournal struct {
	Dir    string
	owners sync.Map
}

type refreshDirectoryScope string

func (j *FileRefreshJournal) RefreshJournalScope() any {
	if j == nil || strings.TrimSpace(j.Dir) == "" {
		return nil
	}
	dir, errAbs := filepath.Abs(j.Dir)
	if errAbs != nil {
		return nil
	}
	if canonical, errCanonical := filepath.EvalSymlinks(dir); errCanonical == nil {
		dir = canonical
	}
	return refreshDirectoryScope(dir)
}

func (j *FileRefreshJournal) open(ctx context.Context, key string, create bool) (*os.Root, error) {
	if errContext := ctx.Err(); errContext != nil {
		return nil, errContext
	}
	if j == nil || strings.TrimSpace(j.Dir) == "" || !ValidRefreshKey(key) {
		return nil, errors.New("invalid refresh journal")
	}
	if create {
		if errMkdir := os.MkdirAll(j.Dir, 0o700); errMkdir != nil {
			return nil, errMkdir
		}
	}
	root, errRoot := os.OpenRoot(j.Dir)
	if errRoot != nil {
		return nil, errRoot
	}
	defer func() { _ = root.Close() }()
	if create {
		if errMkdir := root.Mkdir(refreshDirectory, 0o700); errMkdir != nil && !errors.Is(errMkdir, os.ErrExist) {
			return nil, errMkdir
		}
	}
	return openPrivateRefreshDir(root, refreshDirectory)
}

// Only the configured auth root may be a symlink. Pin each child and check
// its identity before touching anything inside it.
func openPrivateRefreshDir(parent *os.Root, name string) (*os.Root, error) {
	before, errStat := parent.Lstat(name)
	if errStat != nil {
		return nil, errStat
	}
	if !before.IsDir() || !privateRefreshMode(before) {
		return nil, errors.New("unsafe refresh directory")
	}
	child, errOpen := parent.OpenRoot(name)
	if errOpen != nil {
		return nil, errOpen
	}
	opened, errOpened := child.Stat(".")
	after, errAfter := parent.Lstat(name)
	if errOpened != nil || errAfter != nil || !os.SameFile(before, opened) || !os.SameFile(opened, after) || !privateRefreshMode(after) {
		_ = child.Close()
		return nil, errors.New("refresh directory changed")
	}
	return child, nil
}

func privateRefreshMode(info os.FileInfo) bool {
	return runtime.GOOS == "windows" || info.Mode().Perm()&0o077 == 0
}

func (j *FileRefreshJournal) RefreshClaim(ctx context.Context, key string) (bool, error) {
	root, errOpen := j.open(ctx, key, true)
	if errOpen != nil {
		return false, &RefreshPreSendError{Stage: "claim"}
	}
	defer func() { _ = root.Close() }()
	if errMkdir := root.Mkdir(key, 0o700); errMkdir != nil {
		if errors.Is(errMkdir, os.ErrExist) {
			return false, nil
		}
		if definiteRefreshMkdirFailure(errMkdir) {
			return false, &RefreshPreSendError{Stage: "claim"}
		}
		return false, errMkdir
	}
	owner, errOwner := root.Lstat(key)
	if errOwner != nil || !owner.IsDir() || !privateRefreshMode(owner) {
		return false, errors.New("could not identify refresh claim")
	}
	if errSync := syncRefreshClaimDirectories(filepath.Join(j.Dir, refreshDirectory, key), owner); errSync != nil {
		if errRemove := removePendingRefreshClaim(root, key, owner); errRemove != nil {
			return false, errRemove
		}
		return false, &RefreshPreSendError{Stage: "claim"}
	}
	j.owners.Store(key, owner)
	return true, nil
}

func (j *FileRefreshJournal) RefreshRead(ctx context.Context, key string) ([]byte, error) {
	root, errOpen := j.open(ctx, key, false)
	if errOpen != nil {
		return nil, errOpen
	}
	defer func() { _ = root.Close() }()
	claim, errClaim := openPrivateRefreshDir(root, key)
	if errors.Is(errClaim, os.ErrNotExist) {
		return nil, nil
	}
	if errClaim != nil {
		return nil, errClaim
	}
	defer func() { _ = claim.Close() }()
	before, errStat := claim.Lstat("receipt")
	if errors.Is(errStat, os.ErrNotExist) {
		return []byte(PendingRefreshReceipt), nil
	}
	if errStat != nil || !before.Mode().IsRegular() || !privateRefreshMode(before) || before.Size() > MaxRefreshReceiptBytes {
		return nil, errors.New("unsafe refresh receipt")
	}
	file, errFile := openRefreshReceipt(claim)
	if errFile != nil {
		return nil, errFile
	}
	defer func() { _ = file.Close() }()
	opened, errOpened := file.Stat()
	after, errAfter := claim.Lstat("receipt")
	if errOpened != nil || errAfter != nil || !os.SameFile(before, opened) || !os.SameFile(opened, after) || !privateRefreshMode(after) {
		return nil, errors.New("refresh receipt changed")
	}
	data, errRead := io.ReadAll(io.LimitReader(file, MaxRefreshReceiptBytes+1))
	if errRead != nil || len(data) == 0 || len(data) > MaxRefreshReceiptBytes {
		return nil, errors.New("unreadable refresh receipt")
	}
	return data, nil
}

func (j *FileRefreshJournal) RefreshComplete(ctx context.Context, key string, receipt []byte) error {
	root, errOpen := j.open(ctx, key, false)
	if errOpen != nil {
		return errOpen
	}
	defer func() { _ = root.Close() }()
	owner, owned := j.owners.LoadAndDelete(key)
	if !owned || len(receipt) == 0 || len(receipt) > MaxRefreshReceiptBytes {
		return errors.New("missing refresh owner or invalid receipt")
	}
	claim, errClaim := openPrivateRefreshDir(root, key)
	if errClaim != nil {
		return errClaim
	}
	defer func() { _ = claim.Close() }()
	info, errStat := claim.Stat(".")
	if errStat != nil || !os.SameFile(owner.(os.FileInfo), info) {
		return errors.New("refresh claim changed")
	}
	name := ".receipt-" + rand.Text()
	file, errCreate := claim.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if errCreate != nil {
		return errCreate
	}
	defer func() { _ = claim.Remove(name) }()
	_, errWrite := file.Write(receipt)
	if errWrite == nil {
		errWrite = file.Sync()
	}
	if errFile := errors.Join(errWrite, file.Close()); errFile != nil {
		return errFile
	}
	if _, errInstall := authfileguard.InstallStagedFileNoReplace(claim, name, "receipt"); errInstall != nil {
		return errInstall
	}
	return syncRefreshDirectory(claim)
}

func (j *FileRefreshJournal) RefreshRelease(ctx context.Context, key string) error {
	root, errOpen := j.open(ctx, key, false)
	if errOpen != nil {
		return errOpen
	}
	defer func() { _ = root.Close() }()
	owner, owned := j.owners.LoadAndDelete(key)
	if !owned {
		return errors.New("unowned refresh claim")
	}
	return removePendingRefreshClaim(root, key, owner.(os.FileInfo))
}

func removePendingRefreshClaim(root *os.Root, key string, owner os.FileInfo) error {
	info, errStat := root.Lstat(key)
	if errStat != nil || !info.IsDir() || !os.SameFile(info, owner) {
		return errors.New("refresh claim changed")
	}
	// A completed claim is nonempty and cannot be removed this way.
	if errRemove := root.Remove(key); errRemove != nil {
		return errRemove
	}
	return syncRefreshDirectory(root)
}

// Flush the canonical ancestry, including any new auth directory components,
// before allowing OAuth. Windows supports process restart but not directory
// fsync via os.File.Sync.
func syncRefreshClaimDirectories(path string, owner os.FileInfo) error {
	dir, errAbs := filepath.Abs(path)
	if errAbs != nil {
		return errAbs
	}
	dir, errCanonical := filepath.EvalSymlinks(dir)
	if errCanonical != nil {
		return errCanonical
	}
	for {
		root, errOpen := os.OpenRoot(dir)
		if errOpen != nil {
			return errOpen
		}
		if owner != nil {
			info, errStat := root.Stat(".")
			if errStat != nil || !os.SameFile(owner, info) {
				_ = root.Close()
				return errors.New("refresh claim changed before sync")
			}
			owner = nil
		}
		if errSync := errors.Join(syncRefreshDirectory(root), root.Close()); errSync != nil {
			return errSync
		}
		parent := filepath.Dir(dir)
		if runtime.GOOS == "windows" || parent == dir {
			return nil
		}
		dir = parent
	}
}

func syncRefreshDirectory(root *os.Root) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	dir, errOpen := root.Open(".")
	if errOpen != nil {
		return errOpen
	}
	return errors.Join(dir.Sync(), dir.Close())
}
