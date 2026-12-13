package store

import (
	"context"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/filemode"
	"github.com/go-git/go-git/v6/plumbing/object"
	"github.com/go-git/go-git/v6/plumbing/storer"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
)

// Read only the two trees on the requested path. A malformed entry must not
// look like an absent grant, even if the underlying Git store trusts filenames.
func gitRefreshObject(db storer.EncodedObjectStorer, id plumbing.Hash, kind plumbing.ObjectType, limit int64) (*plumbing.MemoryObject, error) {
	raw, err := db.EncodedObject(kind, id)
	if err != nil || raw.Type() != kind || raw.Size() < 0 || raw.Size() > limit {
		return nil, errGitRefreshHistory
	}
	// Both loose objects and decoded packs normally use MemoryObject,
	// whose hash is computed from the bytes rather than a storage path.
	if mem, ok := raw.(*plumbing.MemoryObject); ok {
		if mem.Hash() != id {
			return nil, errGitRefreshHistory
		}
		return mem, nil
	}
	reader, err := raw.Reader()
	if err != nil {
		return nil, errGitRefreshHistory
	}
	obj := &plumbing.MemoryObject{}
	obj.SetType(kind)
	n, errCopy := io.Copy(obj, io.LimitReader(reader, raw.Size()+1))
	if errClose := reader.Close(); errCopy != nil || errClose != nil || n != raw.Size() || obj.Hash() != id {
		return nil, errGitRefreshHistory
	}
	return obj, nil
}

func gitRefreshMessage(shard string) string {
	return "CLIProxyAPI refresh journal v1 " + shard + "\n"
}

func readGitRefreshCommit(db storer.EncodedObjectStorer, id plumbing.Hash, shard string) (*object.Commit, error) {
	raw, err := gitRefreshObject(db, id, plumbing.CommitObject, 1024)
	if err != nil {
		return nil, err
	}
	var commit object.Commit
	if commit.Decode(raw) != nil || commit.Message != gitRefreshMessage(shard) || commit.TreeHash.IsZero() || len(commit.ParentHashes) > 1 {
		return nil, errGitRefreshHistory
	}
	return &commit, nil
}

// A missing or rewound ref is not an empty shard. Walk only the advances
// since the last confirmed tip. A cold reader needs just the current snapshot.
func checkGitRefreshAdvance(ctx context.Context, db storer.EncodedObjectStorer, shard string, old, tip plumbing.Hash) error {
	for !old.IsZero() && tip != old {
		if err := ctx.Err(); err != nil {
			return err
		}
		if tip.IsZero() {
			return errGitRefreshHistory
		}
		c, err := readGitRefreshCommit(db, tip, shard)
		if err != nil || len(c.ParentHashes) != 1 {
			return errGitRefreshHistory
		}
		tip = c.ParentHashes[0]
	}
	return nil
}

type gitRefreshEntry struct {
	root, bucket object.Tree
	value        []byte
}

func readGitRefreshTree(db storer.EncodedObjectStorer, id plumbing.Hash, prefix string, tree *object.Tree) error {
	raw, err := gitRefreshObject(db, id, plumbing.TreeObject, gitRefreshTreeBytes)
	if err != nil {
		return err
	}
	// Tree.Decode tolerates a trailing partial mode. This format has
	// fixed-width entries, so reject incomplete or noncanonical trees.
	width := len("40000 xx\x00") + id.Size()
	if prefix != "" {
		width = len("100644 \x00") + 64 + id.Size()
	}
	if raw.Size()%int64(width) != 0 || tree.Decode(raw) != nil || len(tree.Entries) != int(raw.Size())/width {
		return errGitRefreshHistory
	}
	last := ""
	for _, e := range tree.Entries {
		if e.Hash.IsZero() || e.Name <= last {
			return errGitRefreshHistory
		}
		if prefix == "" {
			if e.Mode != filemode.Dir || len(e.Name) != 2 || strings.Trim(e.Name, "0123456789abcdef") != "" {
				return errGitRefreshHistory
			}
		} else if e.Mode != filemode.Regular || !strings.HasPrefix(e.Name, prefix) || !codex.ValidRefreshKey(e.Name) {
			return errGitRefreshHistory
		}
		last = e.Name
	}
	return nil
}

func gitRefreshIndex(t *object.Tree, name string) (int, bool) {
	return slices.BinarySearchFunc(t.Entries, name, func(e object.TreeEntry, name string) int {
		return strings.Compare(e.Name, name)
	})
}

func readGitRefreshEntry(db storer.EncodedObjectStorer, tip plumbing.Hash, key string) (*gitRefreshEntry, error) {
	entry := &gitRefreshEntry{}
	if tip.IsZero() {
		return entry, nil
	}
	head, err := readGitRefreshCommit(db, tip, key[:2])
	if err != nil {
		return nil, err
	}
	if err = readGitRefreshTree(db, head.TreeHash, "", &entry.root); err != nil {
		return nil, err
	}
	index, found := gitRefreshIndex(&entry.root, key[2:4])
	if !found {
		return entry, nil
	}
	if err = readGitRefreshTree(db, entry.root.Entries[index].Hash, key[:4], &entry.bucket); err != nil {
		return nil, err
	}
	index, found = gitRefreshIndex(&entry.bucket, key)
	if !found {
		return entry, nil
	}
	blob, err := gitRefreshObject(db, entry.bucket.Entries[index].Hash, plumbing.BlobObject, codex.MaxRefreshReceiptBytes)
	if err != nil {
		return nil, err
	}
	reader, err := blob.Reader()
	if err != nil {
		return nil, err
	}
	entry.value, err = io.ReadAll(reader)
	if errClose := reader.Close(); err != nil || errClose != nil {
		return nil, errGitRefreshHistory
	}
	if !gitRefreshPending(entry.value) && !validGitRefreshReceipt(entry.value) {
		return nil, errGitRefreshHistory
	}
	return entry, nil
}

// Every update produces at most one blob, two trees and a single-parent
// commit. The pack never needs to enumerate another shard or walk history.
type gitRefreshChange []plumbing.Hash

func (c gitRefreshChange) tip() plumbing.Hash { return c[len(c)-1] }

func (c *gitRefreshChange) save(db storer.EncodedObjectStorer, obj *plumbing.MemoryObject) (plumbing.Hash, error) {
	id, err := db.SetEncodedObject(obj)
	if err != nil {
		return plumbing.ZeroHash, err
	}
	if id.IsZero() || id != obj.Hash() {
		return plumbing.ZeroHash, errGitRefreshHistory
	}
	*c = append(*c, id)
	return id, nil
}

func (c *gitRefreshChange) editTree(db storer.EncodedObjectStorer, tree *object.Tree, child object.TreeEntry) (plumbing.Hash, error) {
	i, found := gitRefreshIndex(tree, child.Name)
	switch {
	case child.Hash.IsZero():
		if !found {
			return plumbing.ZeroHash, errGitRefreshOwner
		}
		tree.Entries = slices.Delete(tree.Entries, i, i+1)
	case found:
		tree.Entries[i] = child
	default:
		tree.Entries = slices.Insert(tree.Entries, i, child)
	}
	// Drop empty buckets, but always preserve a real root tree and commit.
	if child.Mode == filemode.Regular && len(tree.Entries) == 0 {
		return plumbing.ZeroHash, nil
	}
	raw := &plumbing.MemoryObject{}
	if err := tree.Encode(raw); err != nil {
		return plumbing.ZeroHash, err
	}
	return c.save(db, raw)
}

func (e *gitRefreshEntry) commit(db storer.EncodedObjectStorer, parent plumbing.Hash, key string, value []byte) (gitRefreshChange, error) {
	change := make(gitRefreshChange, 0, 4)
	var blob plumbing.Hash
	if value != nil {
		raw := &plumbing.MemoryObject{}
		raw.SetType(plumbing.BlobObject)
		if _, err := raw.Write(value); err != nil {
			return nil, err
		}
		id, err := change.save(db, raw)
		if err != nil {
			return nil, err
		}
		blob = id
	}
	bucket, err := change.editTree(db, &e.bucket, object.TreeEntry{Name: key, Mode: filemode.Regular, Hash: blob})
	if err != nil {
		return nil, err
	}
	root, err := change.editTree(db, &e.root, object.TreeEntry{Name: key[2:4], Mode: filemode.Dir, Hash: bucket})
	if err != nil {
		return nil, err
	}
	author := object.Signature{Name: "CLIProxyAPI", Email: "refresh@cliproxyapi.local", When: time.Now().UTC()}
	commit := &object.Commit{Author: author, Committer: author, TreeHash: root, Message: gitRefreshMessage(key[:2])}
	if !parent.IsZero() {
		commit.ParentHashes = []plumbing.Hash{parent}
	}
	raw := &plumbing.MemoryObject{}
	if err = commit.Encode(raw); err != nil {
		return nil, err
	}
	_, err = change.save(db, raw)
	return change, err
}
