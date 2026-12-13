package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/go-git/go-billy/v6/osfs"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/format/packfile"
	"github.com/go-git/go-git/v6/plumbing/protocol/packp"
	"github.com/go-git/go-git/v6/plumbing/protocol/packp/capability"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/storage"
	"github.com/go-git/go-git/v6/storage/filesystem"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

type gitRefreshSession struct {
	shard   string
	name    plumbing.ReferenceName
	objects storage.Storer
	local   *os.Root // file remotes only
	private *os.Root
	last    plumbing.Hash
	ep      *transport.Endpoint
	auth    transport.AuthMethod
}

// Keep the cache out of the worktree, normal Git object database and refs.
// Cache loose objects rather than creating one indexed pack per small update.
// Shallow boundaries belong to a cold fetch, never to another shard.
type gitRefreshCache struct{ storage.Storer }

func (gitRefreshCache) Shallow() ([]plumbing.Hash, error) { return nil, nil }
func (gitRefreshCache) SetShallow([]plumbing.Hash) error  { return nil }

func (store *GitTokenStore) runGitRefresh(ctx context.Context, key string, op *gitRefreshOperation) (result error) {
	if !codex.ValidRefreshKey(key) || ctx.Err() != nil {
		return errGitRefreshWrite
	}
	ep, err := transport.NewEndpoint(store.remote)
	if err != nil {
		return err
	}
	s := &gitRefreshSession{shard: key[:2], name: plumbing.ReferenceName(gitRefreshNamespace + key[:2]), ep: ep, auth: store.gitAuth()}
	var root *os.Root
	dir := "cliproxy-refresh-v1"
	if ep.Protocol == "file" {
		// Resolve bare repositories, worktrees and aliases just like go-git.
		backend, errLoad := transport.DefaultLoader.Load(ep)
		if errLoad != nil {
			return errLoad
		}
		db, ok := backend.(*filesystem.Storage)
		if !ok {
			return errGitRefreshWrite
		}
		defer func() { result = errors.Join(result, db.Close()) }()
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
		root, err = os.OpenRoot(db.Filesystem().Root())
		s.local, s.objects = root, db
	} else {
		base := store.repoDirSnapshot()
		if base == "" {
			return errGitRefreshWrite
		}
		root, err = os.OpenRoot(filepath.Join(base, ".git"))
		// Use the complete endpoint identity. Repositories with the same
		// basename or different paths on one server must never share tips.
		identity := *ep
		identity.Password = ""
		digest := sha256.Sum256([]byte(identity.String()))
		dir = filepath.Join(dir, hex.EncodeToString(digest[:]))
	}
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, root.Close()) }()
	s.private, err = openGitRefreshDirectory(root, dir)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, s.private.Close()) }()
	unlock, err := authfileguard.LockRootTargetContext(ctx, s.private, s.shard)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, unlock()) }()
	if s.local == nil {
		if err = s.private.MkdirAll(filepath.Join("objects", "pack"), 0o700); err != nil {
			return err
		}
		db := filesystem.NewStorage(osfs.New(s.private.Name(), osfs.WithBoundOS()), nil)
		defer func() { result = errors.Join(result, db.Close()) }()
		s.objects = gitRefreshCache{db}
	}
	s.last, err = readGitRefreshHash(s.private, "tip-"+s.shard)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return errGitRefreshHistory
	}
	return op.run(ctx, s, key)
}

func openGitRefreshDirectory(root *os.Root, path string) (*os.Root, error) {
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

func readGitRefreshHash(root *os.Root, path string) (plumbing.Hash, error) {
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

func (s *gitRefreshSession) localTip() (plumbing.Hash, error) {
	// go-git can fall back to packed-refs after *any* loose ref read
	// failure. Only a genuinely absent loose ref permits that fallback.
	tip, err := readGitRefreshHash(s.local, filepath.FromSlash(s.name.String()))
	if !errors.Is(err, fs.ErrNotExist) {
		return tip, err
	}
	ref, err := s.objects.Reference(s.name)
	if errors.Is(err, plumbing.ErrReferenceNotFound) {
		return plumbing.ZeroHash, nil
	}
	if err != nil || ref.Type() != plumbing.HashReference || ref.Hash().IsZero() {
		return plumbing.ZeroHash, errGitRefreshHistory
	}
	return ref.Hash(), nil
}

func (s *gitRefreshSession) loadTip(ctx context.Context) (tip plumbing.Hash, err error) {
	if s.local != nil {
		tip, err = s.localTip()
	} else {
		tip, err = s.fetch(ctx, plumbing.ZeroHash)
	}
	if err != nil {
		return plumbing.ZeroHash, err
	}
	if err = checkGitRefreshAdvance(ctx, s.objects, s.shard, s.last, tip); err != nil {
		return plumbing.ZeroHash, err
	}
	return tip, nil
}

func (s *gitRefreshSession) remember(tip plumbing.Hash) error {
	if tip == s.last {
		return nil
	}
	if err := writeGitRefreshHash(s.private, "tip-"+s.shard, "tmp-"+rand.Text(), tip, nil); err != nil {
		return err
	}
	s.last = tip
	return nil
}

// Use the Git lockfile protocol for refs. The old value is checked after
// acquiring the exclusive lock and before the atomic rename, including when
// the prior value was packed or absent. Never remove a foreign lock.
func writeGitRefreshHash(root *os.Root, name, lock string, tip plumbing.Hash, check func() error) (result error) {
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

func (s *gitRefreshSession) publish(ctx context.Context, old plumbing.Hash, change gitRefreshChange) (result error) {
	if s.local == nil {
		return s.push(ctx, old, change)
	}
	// The in-process file transport does not compare the old hash on update
	// and truncates loose refs in place. Sync immutable objects before CAS.
	for _, id := range change {
		hexID := id.String()
		dir := filepath.Join("objects", hexID[:2])
		f, err := s.local.OpenFile(filepath.Join(dir, hexID[2:]), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		if err = errors.Join(f.Sync(), f.Close(), syncAuthSnapshotDirectoryAt(s.local, dir)); err != nil {
			return err
		}
	}
	if err := syncAuthSnapshotDirectoryAt(s.local, "objects"); err != nil {
		return err
	}
	dir, err := openGitRefreshDirectory(s.local, filepath.Dir(filepath.FromSlash(s.name.String())))
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, dir.Close()) }()
	return writeGitRefreshHash(dir, s.shard, s.shard+".lock", change.tip(), func() error {
		current, err := s.localTip()
		if err != nil || current != old {
			return errGitRefreshWrite
		}
		return ctx.Err()
	})
}

func (s *gitRefreshSession) connect(ctx context.Context, service transport.Service) (transport.Connection, error) {
	client, err := transport.Get(s.ep.Protocol)
	if err != nil {
		return nil, err
	}
	ep := *s.ep
	session, err := client.NewSession(s.objects, &ep, s.auth)
	if err != nil {
		return nil, err
	}
	conn, err := session.Handshake(ctx, service)
	if err != nil {
		return nil, err
	}
	caps := conn.Capabilities()
	if caps == nil {
		return nil, errors.Join(errGitRefreshWrite, conn.Close())
	}
	for _, format := range caps.Get(capability.ObjectFormat) {
		if format != "sha1" {
			return nil, errors.Join(errGitRefreshHistory, conn.Close())
		}
	}
	return conn, nil
}

func (s *gitRefreshSession) fetch(ctx context.Context, repair plumbing.Hash) (tip plumbing.Hash, result error) {
	conn, err := s.connect(ctx, transport.UploadPackService)
	if errors.Is(err, transport.ErrEmptyRemoteRepository) {
		return tip, nil
	}
	if err != nil {
		return tip, err
	}
	defer func() { result = errors.Join(result, conn.Close()) }()
	// Protocol v0/v1 already advertises refs during the handshake. Only
	// request the selected tip, with no follow-tags or separate list call.
	refs, err := conn.GetRemoteRefs(ctx)
	if errors.Is(err, transport.ErrEmptyRemoteRepository) {
		return tip, nil
	}
	if err != nil {
		return tip, err
	}
	for _, ref := range refs {
		if ref.Name() != s.name {
			continue
		}
		if ref.Type() != plumbing.HashReference || ref.Hash().IsZero() || !tip.IsZero() {
			return tip, errGitRefreshHistory
		}
		tip = ref.Hash()
	}
	if !repair.IsZero() && tip != repair {
		return tip, errGitRefreshHistory
	}
	if tip.IsZero() || (tip == s.last && repair.IsZero()) {
		return tip, nil
	}
	req := &transport.FetchRequest{Wants: []plumbing.Hash{tip}}
	if s.last.IsZero() || !repair.IsZero() {
		req.Depth = 1
	} else {
		req.Haves = []plumbing.Hash{s.last}
	}
	return tip, conn.Fetch(ctx, req)
}

func (s *gitRefreshSession) push(ctx context.Context, old plumbing.Hash, change gitRefreshChange) (result error) {
	var pack bytes.Buffer
	if _, err := packfile.NewEncoder(&pack, s.objects, true).Encode(change, 0); err != nil {
		return err
	}
	conn, err := s.connect(ctx, transport.ReceivePackService)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, conn.Close()) }()
	if !conn.Capabilities().Supports(capability.ReportStatus) {
		return errGitRefreshWrite
	}
	// This is one compare-and-swap, including Old=zero for the first
	// writer. The only possible new tip is a child of this exact old tip.
	return conn.Push(ctx, &transport.PushRequest{
		Commands: []*packp.Command{{Name: s.name, Old: old, New: change.tip()}},
		Packfile: io.NopCloser(&pack),
	})
}

// The Git client can accept a successful unpack without a per-ref report.
// Check the advertised tip (or a descendant retaining our value) before
// granting ownership or returning a successful receipt to the caller.
func (s *gitRefreshSession) confirm(ctx context.Context, published plumbing.Hash, key string, value []byte) error {
	if s.local != nil {
		return s.remember(published)
	}
	probe := *s
	probe.last = published
	observed, err := probe.loadTip(ctx)
	if err != nil {
		return errGitRefreshWrite
	}
	if observed != published {
		live, err := readGitRefreshEntry(s.objects, observed, key)
		if err != nil || !bytes.Equal(live.value, value) {
			return errGitRefreshWrite
		}
	}
	return s.remember(observed)
}
