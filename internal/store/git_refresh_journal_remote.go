package store

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"runtime"

	"github.com/go-git/go-billy/v6"
	"github.com/go-git/go-billy/v6/osfs"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	gitformat "github.com/go-git/go-git/v6/plumbing/format/config"
	"github.com/go-git/go-git/v6/plumbing/format/objfile"
	"github.com/go-git/go-git/v6/plumbing/format/packfile"
	"github.com/go-git/go-git/v6/plumbing/protocol"
	"github.com/go-git/go-git/v6/plumbing/protocol/capability"
	"github.com/go-git/go-git/v6/plumbing/protocol/packp"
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
	ep      *url.URL
	client  *client.Client
}

// Keep the cache out of the worktree, normal Git object database and refs.
// Cache loose objects rather than creating one indexed pack per small update.
// Shallow boundaries belong to a cold fetch, never to another shard.
type gitRefreshCache struct{ storage.Storer }

func (gitRefreshCache) Shallow() ([]plumbing.Hash, error) { return nil, nil }
func (gitRefreshCache) SetShallow([]plumbing.Hash) error  { return nil }

func (j *gitRefreshJournal) runGitRefresh(ctx context.Context, key string, op *gitRefreshOperation) (result error) {
	if !codex.ValidRefreshKey(key) || ctx.Err() != nil {
		return errGitRefreshWrite
	}
	store := j.store
	ep, err := transport.ParseURL(store.remote)
	if err != nil {
		return err
	}
	s := &gitRefreshSession{shard: key[:2], name: plumbing.ReferenceName(gitRefreshNamespace + key[:2]), ep: ep}
	var root *os.Root
	dir := "cliproxy-refresh-v1"
	if ep.Scheme == "file" {
		// Resolve bare repositories, worktrees and aliases just like go-git.
		backend, errLoad := (gitStoreFileLoader{}).Load(ep)
		if errLoad != nil {
			return errLoad
		}
		db, ok := backend.(*filesystem.Storage)
		if !ok {
			return errGitRefreshWrite
		}
		defer func() { result = errors.Join(result, db.Close()) }()
		if err := validateGitFileRefs(db); err != nil {
			return err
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
		s.client = client.New(j.options...)
		defer func() { result = errors.Join(result, s.client.Close()) }()
		digest := gitRemoteDigest(ep)
		dir = filepath.Join(dir, hex.EncodeToString(digest[:]))
	}
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, root.Close()) }()
	s.private, err = openGitLocalDirectory(root, dir, 0o700)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, s.private.Close()) }()
	unlock, err := authfileguard.LockRootTargetContext(ctx, s.private, s.shard)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, unlock()) }()
	if s.local != nil && runtime.GOOS == "windows" {
		// go-git marks the final object read-only. Flush its writable
		// temporary handle before the rename instead of reopening for write.
		rooted, errRoot := osfs.FromRoot(s.local)
		if errRoot != nil {
			return errRoot
		}
		db := filesystem.NewStorage(gitRefreshSyncFS{rooted}, nil)
		defer func() { result = errors.Join(result, db.Close()) }()
		s.objects = db
	} else if s.local == nil {
		if err = s.private.MkdirAll(filepath.Join("objects", "pack"), 0o700); err != nil {
			return err
		}
		db := filesystem.NewStorage(osfs.New(s.private.Name(), osfs.WithBoundOS()), nil)
		defer func() { result = errors.Join(result, db.Close()) }()
		s.objects = gitRefreshCache{db}
	}
	s.last, err = readGitLocalHash(s.private, "tip-"+s.shard, false)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return errGitRefreshHistory
	}
	return op.run(ctx, s, key)
}

func (s *gitRefreshSession) loadTip(ctx context.Context) (tip plumbing.Hash, err error) {
	if s.local != nil {
		tip, err = readGitLocalRef(s.local, s.objects, s.name)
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
	if err := writeGitLocalFile(s.private, "tip-"+s.shard, "tmp-"+rand.Text(), []byte(tip.String()+"\n"), nil); err != nil {
		return err
	}
	s.last = tip
	return nil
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
		// A pre-existing loose object can be reused by go-git. Check its bytes before publishing the reference.
		f, err := s.local.Open(filepath.Join(dir, hexID[2:]))
		if err != nil {
			return err
		}
		err = verifyGitRefreshFile(f, id)
		if err == nil && runtime.GOOS != "windows" {
			err = f.Sync()
		}
		if err = errors.Join(err, f.Close(), syncAuthSnapshotDirectoryAt(s.local, dir)); err != nil {
			return err
		}
	}
	if err := syncAuthSnapshotDirectoryAt(s.local, "objects"); err != nil {
		return err
	}
	return compareAndSwapGitLocalRef(ctx, s.local, s.objects, s.name, old, change.tip())
}

type gitRefreshSyncFS struct{ *osfs.RootOS }

func (fs gitRefreshSyncFS) TempFile(dir, prefix string) (billy.File, error) {
	f, err := fs.RootOS.TempFile(dir, prefix)
	if err != nil {
		return nil, err
	}
	return &gitRefreshSyncFile{File: f, fs: fs.RootOS}, nil
}

type gitRefreshSyncFile struct {
	billy.File
	fs *osfs.RootOS
}

func (f *gitRefreshSyncFile) Close() error {
	err := errGitRefreshWrite
	if syncer, ok := f.File.(billy.Syncer); ok {
		err = syncer.Sync()
	}
	if err = errors.Join(err, f.File.Close()); err != nil {
		return errors.Join(err, f.fs.Remove(f.Name()))
	}
	return nil
}

func verifyGitRefreshFile(f *os.File, id plumbing.Hash) (result error) {
	reader, err := objfile.NewReader(f, gitformat.SHA1)
	if err != nil {
		return errGitRefreshHistory
	}
	defer func() { result = errors.Join(result, reader.Close()) }()
	_, size, err := reader.Header()
	if err != nil || size < 0 || size > gitRefreshTreeBytes {
		return errGitRefreshHistory
	}
	n, err := io.Copy(io.Discard, io.LimitReader(reader, size+1))
	if err != nil || n != size || reader.Hash() != id {
		return errGitRefreshHistory
	}
	return nil
}

func (s *gitRefreshSession) connect(ctx context.Context, service string) (transport.Session, error) {
	ep := *s.ep
	req := &transport.Request{URL: &ep, Command: service}
	if service == transport.UploadPackService {
		req.Protocol = protocol.V2
	}
	conn, err := s.client.Handshake(ctx, req)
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
	// Narrow v2 ls-refs to this shard. Older servers advertise all refs
	// with the handshake, so still require the exact name below.
	refs, err := conn.GetRemoteRefs(ctx, &transport.GetRemoteRefsOptions{RefPrefixes: []string{s.name.String()}})
	if errors.Is(err, transport.ErrEmptyRemoteRepository) {
		return tip, nil
	}
	if err != nil {
		return tip, err
	}
	for _, ref := range refs.References {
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
	return tip, conn.Fetch(ctx, s.objects, req)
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
	return conn.Push(ctx, s.objects, &transport.PushRequest{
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
