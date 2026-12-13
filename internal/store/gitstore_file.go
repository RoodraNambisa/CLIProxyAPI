package store

import (
	"context"
	"errors"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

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
	resolved, err := gitFileRepositoryPath(ep.Path)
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
	dirMode := fs.FileMode(0o700)
	var branchMode fs.FileMode
	if name.IsBranch() {
		cfg, errConfig := db.Config()
		if errConfig != nil {
			return errConfig
		}
		branchMode = gitSharedRefMode(cfg.Raw.Section("core").Option("sharedrepository"))
		if branchMode&0o040 != 0 {
			dirMode = 0o770
		}
		if branchMode&0o004 != 0 {
			dirMode |= 0o005
		}
	}
	dir, err := openGitLocalDirectory(root, filepath.Dir(path), dirMode)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, dir.Close()) }()
	base := filepath.Base(path)
	return writeGitLocalFile(dir, base, base+".lock", []byte(next.String()+"\n"), func(f *os.File) error {
		current, err := readGitLocalRef(root, db, name)
		if err != nil {
			return err
		}
		if current != old {
			return git.ErrNonFastForwardUpdate
		}
		if name.IsBranch() {
			// Preserve an existing branch's permissions across the rename.
			// Receipt refs and private checkpoints always remain owner-only.
			info, errStat := dir.Lstat(base)
			switch {
			case errStat == nil && info.Mode().IsRegular():
				if err = f.Chmod(info.Mode().Perm() & 0o666); err != nil {
					return err
				}
			case errors.Is(errStat, fs.ErrNotExist):
				if branchMode != 0 {
					if err = f.Chmod(branchMode); err != nil {
						return err
					}
				}
			default:
				return errGitRefreshHistory
			}
		}
		return ctx.Err()
	})
}

func gitSharedRefMode(value string) fs.FileMode {
	value = strings.TrimSpace(strings.ToLower(value))
	switch value {
	case "1", "true", "yes", "on", "group":
		return 0o660
	case "2", "all", "world", "everybody":
		return 0o664
	}
	if n, err := strconv.ParseUint(value, 8, 16); err == nil && n&0o600 == 0o600 {
		return fs.FileMode(n) & 0o666
	}
	return 0
}

func openGitLocalDirectory(root *os.Root, path string, mode fs.FileMode) (*os.Root, error) {
	info, err := root.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		if err = mkdirAuthDirectoriesAtRoot(root, path, mode); err != nil {
			return nil, err
		}
		info, err = root.Lstat(path)
	}
	if err != nil || !info.IsDir() {
		return nil, errGitRefreshHistory
	}
	return root.OpenRoot(path)
}

func readGitLocalHash(root *os.Root, path string, branch bool) (plumbing.Hash, error) {
	info, err := root.Lstat(path)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	if !info.Mode().IsRegular() || info.Size() < 40 || info.Size() > 42 {
		return plumbing.ZeroHash, errGitRefreshHistory
	}
	raw, err := root.ReadFile(path)
	if err != nil || len(raw) < 40 {
		return plumbing.ZeroHash, errGitRefreshHistory
	}
	// Native Git also accepts a missing final LF or a CRLF in loose
	// branch refs. Keep the canonical format mandatory for private tips.
	if ending := string(raw[40:]); ending != "\n" && (!branch || ending != "" && ending != "\r\n") {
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
	tip, err := readGitLocalHash(root, filepath.FromSlash(name.String()), name.IsBranch())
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
func writeGitLocalFile(root *os.Root, name, lock string, data []byte, check func(*os.File) error) (result error) {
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
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err == nil && check != nil {
		err = check(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = root.Rename(lock, name); err != nil {
		return err
	}
	renamed = true
	return syncAuthSnapshotDirectory(root)
}
