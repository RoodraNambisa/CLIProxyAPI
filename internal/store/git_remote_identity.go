package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-git/go-git/v6"
	"github.com/go-git/go-git/v6/config"
	"github.com/go-git/go-git/v6/plumbing/transport"
	"github.com/go-git/go-git/v6/storage/memory"
)

var errGitOriginChanged = errors.New("git token store: configured repository differs from cached origin; use a separate mirror")

// Keep the original journal namespace for spaces and default ports.
// Preserve the SSH user but exclude transport passwords from the local key.
func gitRemoteDigest(endpoint *url.URL) [sha256.Size]byte {
	u := *endpoint
	if u.User != nil {
		if name := u.User.Username(); name != "" {
			u.User = url.User(name)
		} else {
			u.User = nil
		}
	}
	host := strings.ToLower(u.Host)
	if port := u.Port(); port != "" {
		switch u.Scheme + ":" + port {
		case "https:443", "http:80", "ssh:22", "git:9418":
			host = strings.TrimSuffix(host, ":"+port)
		}
	}
	u.Host = host
	// Keep escaped HTTP path separators distinct. SSH executes relative
	// SCP paths from the user's home, unlike absolute ssh:// paths.
	path := strings.ReplaceAll(u.EscapedPath(), "%20", " ")
	if host != "" && path != "" && path[0] != '/' {
		path = "\x00" + path
	}
	u.Path, u.RawPath = "", ""
	query, fragment := u.RawQuery, u.EscapedFragment()
	u.RawQuery, u.Fragment, u.RawFragment = "", "", ""
	u.ForceQuery = false
	key := u.String() + path
	if query != "" {
		key += "?" + query
	}
	if fragment != "" {
		key += "#" + fragment
	}
	return sha256.Sum256([]byte(key))
}

// The worktree, credential pushes and independent receipt journal must all
// use the configured repository, including when a cache directory is reused.
func (s *GitTokenStore) checkGitOrigin(remote *git.Remote) error {
	if remote == nil || len(remote.Config().URLs) == 0 {
		return errGitOriginChanged
	}
	for _, raw := range remote.Config().URLs {
		if raw == s.remote {
			continue
		}
		current, err := transport.ParseURL(raw)
		configured, errConfigured := transport.ParseURL(s.remote)
		if err != nil || errConfigured != nil || current.Scheme != configured.Scheme {
			return errGitOriginChanged
		}
		if current.Scheme == "file" {
			// Accept filesystem aliases only when both resolve to the same repo.
			a, errA := gitFileRepositoryPath(current.Path)
			b, errB := gitFileRepositoryPath(configured.Path)
			if errA != nil || errB != nil || a != b {
				return errGitOriginChanged
			}
		} else if gitRemoteDigest(current) != gitRemoteDigest(configured) {
			return errGitOriginChanged
		}
	}
	return nil
}

// In protocol v0 an otherwise empty repository may advertise receipt refs
// without HEAD. Do not initialize over an unresolved branch or unrelated refs.
func (s *GitTokenStore) onlyRefreshRefs(ctx context.Context) bool {
	remote := git.NewRemote(memory.NewStorage(), &config.RemoteConfig{Name: "origin", URLs: []string{s.remote}})
	refs, err := remote.ListContext(ctx, &git.ListOptions{ClientOptions: s.gitClientOptions()})
	if err != nil || len(refs) == 0 {
		return false
	}
	for _, ref := range refs {
		if ref == nil || !strings.HasPrefix(ref.Name().String(), gitRefreshNamespace) {
			return false
		}
	}
	return true
}

func gitFileRepositoryPath(path string) (string, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(path)
	if errors.Is(err, os.ErrNotExist) {
		resolved, err = filepath.EvalSymlinks(path + ".git")
	}
	return resolved, err
}

// Standalone journals can operate without a checkout. When a mirror exists,
// verify its binding before issuing a claim, even if bootstrap was skipped.
func (s *GitTokenStore) gitJournalOriginMatches() bool {
	base := s.repoDirSnapshot()
	if base == "" {
		return true
	}
	info, err := os.Lstat(filepath.Join(base, ".git"))
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	if err != nil || !info.IsDir() {
		return false
	}
	if _, err = readGitConfigCheckpoint(base, s.remote); err != nil {
		return false
	}
	repo, err := git.PlainOpen(base)
	if err != nil {
		return false
	}
	origin, err := repo.Remote("origin")
	return err == nil && s.checkGitOrigin(origin) == nil
}
