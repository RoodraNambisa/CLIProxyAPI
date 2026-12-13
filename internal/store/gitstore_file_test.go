package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/plumbing"
	"github.com/go-git/go-git/v6/plumbing/client"
	"github.com/go-git/go-git/v6/plumbing/transport"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type gitStoreRacingTransport struct {
	transport.Transport
	afterAdvertisement func() error
}

func (r gitStoreRacingTransport) Handshake(ctx context.Context, req *transport.Request) (transport.Session, error) {
	sess, err := r.Transport.Handshake(ctx, req)
	if err == nil && req.Command == transport.ReceivePackService {
		if err = r.afterAdvertisement(); err != nil {
			_ = sess.Close()
			return nil, err
		}
	}
	return sess, err
}

func TestGitTokenStoreFileLeaseDuringReceivePack(t *testing.T) {
	for _, action := range []string{"advance", "lock"} {
		t.Run(action, func(t *testing.T) {
			root := t.TempDir()
			remote := setupGitRemoteRepository(t, root, "main", testBranchSpec{name: "main", contents: "original"}, testBranchSpec{name: "winner", contents: "peer"})
			repo, err := git.PlainOpen(remote)
			if err != nil {
				t.Fatal(err)
			}
			main := plumbing.NewBranchReferenceName("main")
			initial, err := repo.Reference(main, false)
			if err != nil {
				t.Fatal(err)
			}
			peer, err := repo.Reference(plumbing.NewBranchReferenceName("winner"), false)
			if err != nil {
				t.Fatal(err)
			}
			store := NewGitTokenStore(remote, "", "", "main")
			store.SetBaseDir(filepath.Join(root, "work", "auths"))
			if err = store.EnsureRepository(); err != nil {
				t.Fatal(err)
			}
			lock := filepath.Join(remote, "refs", "heads", "main.lock")
			want := initial.Hash()
			intervened := false
			store.pushRepoContext = func(ctx context.Context, local *git.Repository, opts *git.PushOptions) error {
				cl := client.New(opts.ClientOptions...)
				defer cl.Close()
				tr, err := cl.Transport("file")
				if err != nil {
					return err
				}
				// Let the client observe the old value, then race the actual ref update.
				racing := gitStoreRacingTransport{tr, func() error {
					if action == "advance" {
						want = peer.Hash()
						err = repo.Storer.SetReference(plumbing.NewHashReference(main, want))
					} else {
						err = os.WriteFile(lock, []byte("foreign"), 0600)
					}
					intervened = err == nil
					return err
				}}
				opts.ClientOptions = append(opts.ClientOptions, client.WithTransport("file", racing))
				return local.PushContext(ctx, opts)
			}
			_, err = store.Save(t.Context(), &cliproxyauth.Auth{ID: "fixture.json", FileName: "fixture.json", Provider: "codex", Metadata: map[string]any{"type": "codex", "access_token": "synthetic"}})
			if !intervened {
				t.Fatalf("race not exercised: %v", err)
			}
			if err == nil {
				t.Error("push acknowledged despite concurrent writer")
			}
			current, err := repo.Reference(main, false)
			if err != nil || current.Hash() != want {
				t.Fatalf("remote branch replaced: %v, %v; want %s", current, err, want)
			}
			if action == "lock" {
				if data, err := os.ReadFile(lock); err != nil || string(data) != "foreign" {
					t.Fatalf("foreign lock changed: %v", err)
				}
			}
		})
	}
}
