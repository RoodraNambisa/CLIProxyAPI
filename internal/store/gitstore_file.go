package store

import (
	"context"
	"errors"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/storage"
	"github.com/go-git/go-git/v6/storage/filesystem"
)

// Resolve only the configured repository path. The bounded file transport
// rejects absolute symlinks during chroot, even aliases of the same Git dir.
// Keep go-git's own repository discovery and path checks inside that root.
type gitStoreFileLoader struct {
	ctx      context.Context
	expected gitRemotePrecondition
}

func (l gitStoreFileLoader) Load(u *url.URL) (storage.Storer, error) {
	if u == nil || u.Scheme != "file" || u.Path == "" {
		return nil, transport.ErrRepositoryNotFound
	}
	ep := *u
	path, err := filepath.Abs(ep.Path)
	if err != nil {
		return nil, err
	}
	resolved, err := filepath.EvalSymlinks(path)
	if errors.Is(err, fs.ErrNotExist) {
		// Preserve go-git's fallback to a bare repository ending in .git.
		resolved, err = filepath.EvalSymlinks(path + ".git")
	}
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, transport.ErrRepositoryNotFound
		}
		return nil, err
	}
	ep.Path = resolved
	st, err := transport.DefaultLoader.Load(&ep)
	if err != nil || l.expected.branch == "" {
		return st, err
	}
	db, ok := st.(*filesystem.Storage)
	if !ok {
		return nil, transport.ErrUpdateReference
	}
	if err = validateGitFileRefs(db); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &gitStoreFilePush{Storage: db, loader: l}, nil
}

// The in-process receive-pack checks existence, but calls SetReference
// without comparing the advertised hash. Enforce the lease at the actual
// write, including when the expected branch does not exist yet.
type gitStoreFilePush struct {
	*filesystem.Storage
	loader gitStoreFileLoader
}

func (s *gitStoreFilePush) SetReference(ref *plumbing.Reference) (result error) {
	expected := s.loader.expected
	if ref == nil || ref.Type() != plumbing.HashReference || ref.Name() != expected.branch || !ref.Name().IsBranch() || expected.exists == expected.hash.IsZero() {
		return transport.ErrUpdateReference
	}
	root, err := os.OpenRoot(s.Filesystem().Root())
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, root.Close()) }()
	return compareAndSwapGitLocalRef(s.loader.ctx, root, s.Storage, ref.Name(), expected.hash, ref.Hash())
}

func validateGitFileRefs(db *filesystem.Storage) error {
	cfg, errConfig := db.Config()
	if errConfig != nil {
		return errConfig
	}
	// Our loose ref CAS and go-git's pack encoder require files and SHA-1.
	extensions := cfg.Raw.Section("extensions")
	if format := extensions.Option("objectformat"); format != "" && format != "sha1" {
		return errGitRefreshHistory
	}
	if refs := extensions.Option("refstorage"); refs != "" && refs != "files" {
		return errGitRefreshHistory
	}

	return nil
}

func compareAndSwapGitLocalRef(ctx context.Context, root *os.Root, db storage.Storer, name plumbing.ReferenceName, old, next plumbing.Hash) (result error) {
	if name.Validate() != nil || next.IsZero() || next.HexSize() != 40 {
		return transport.ErrUpdateReference
	}
	path := filepath.FromSlash(name.String())
	dir, err := openGitLocalDirectory(root, filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, dir.Close()) }()
	base := filepath.Base(path)
	return writeGitLocalHash(dir, base, base+".lock", next, func() error {
		current, err := readGitLocalRef(root, db, name)
		if err != nil {
			return err
		}
		if current != old {
			return git.ErrNonFastForwardUpdate
		}
		return ctx.Err()
	})
}

func openGitLocalDirectory(root *os.Root, path string) (*os.Root, error) {
	info, err := root.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		if err = mkdirAuthDirectoriesAtRoot(root, path, 0o700); err != nil {
			return nil, err
		}
		info, err = root.Lstat(path)
	}
	if err != nil || !info.IsDir() {
		return nil, errGitRefreshHistory
	}
	return root.OpenRoot(path)
}

func readGitLocalHash(root *os.Root, path string) (plumbing.Hash, error) {
	info, err := root.Lstat(path)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	if !info.Mode().IsRegular() || info.Size() != 41 {
		return plumbing.ZeroHash, errGitRefreshHistory
	}
	raw, err := root.ReadFile(path)
	if err != nil || len(raw) != 41 || raw[40] != '\n' {
		return plumbing.ZeroHash, errGitRefreshHistory
	}
	hash, ok := plumbing.FromHex(string(raw[:40]))
	if !ok || hash.IsZero() {
		return plumbing.ZeroHash, errGitRefreshHistory
	}
	return hash, nil
}

func readGitLocalRef(root *os.Root, db storage.Storer, name plumbing.ReferenceName) (plumbing.Hash, error) {
	// go-git can fall back to packed-refs after *any* loose ref read
	// failure. Only a genuinely absent loose ref permits that fallback.
	tip, err := readGitLocalHash(root, filepath.FromSlash(name.String()))
	if !errors.Is(err, fs.ErrNotExist) {
		return tip, err
	}
	ref, err := db.Reference(name)
	if errors.Is(err, plumbing.ErrReferenceNotFound) {
		return plumbing.ZeroHash, nil
	}
	if err != nil || ref.Type() != plumbing.HashReference || ref.Hash().IsZero() {
		return plumbing.ZeroHash, errGitRefreshHistory
	}
	return ref.Hash(), nil
}

// Use the Git lockfile protocol for refs. The old value is checked after
// acquiring the exclusive lock and before the atomic rename, including when
// the prior value was packed or absent. Never remove a foreign lock.
func writeGitLocalHash(root *os.Root, name, lock string, tip plumbing.Hash, check func() error) (result error) {
	f, err := root.OpenFile(lock, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	renamed := false
	defer func() {
		if !renamed {
			result = errors.Join(result, root.Remove(lock))
		}
	}()
	_, err = f.WriteString(tip.String() + "\n")
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if check != nil {
		if err = check(); err != nil {
			return err
		}
	}
	if err = root.Rename(lock, name); err != nil {
		return err
	}
	renamed = true
	return syncAuthSnapshotDirectory(root)
}
