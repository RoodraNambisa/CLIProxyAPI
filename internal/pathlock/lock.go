// Package pathlock coordinates access to overlapping sets of file paths within
// one process. It does not take filesystem locks or authorize file access.
package pathlock

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
)

type pathLock struct {
	token chan struct{}
	refs  int
}

// Set shares locks only between its callers. Its zero value is ready to use.
// The directory only holds paths with active owners or waiters.
type Set struct {
	mu      sync.Mutex
	entries map[string]*pathLock
}

// Lock acquires all paths in a stable order and returns an idempotent release.
func (s *Set) Lock(paths ...string) func() {
	unlock, _ := s.LockContext(context.Background(), paths...)
	return unlock
}

// LockContext covers the path supplied by the caller and its resolved target.
// A symlink can change while waiting. Recheck the targets after acquiring all
// locks, and restart in the same order if the set of paths changed.
func (s *Set) LockContext(ctx context.Context, paths ...string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lexical := make([]string, 0, len(paths))
	for _, p := range paths {
		if key := pathLexicalKey(p); key != "" {
			lexical = append(lexical, key)
		}
	}
	keys := lockKeys(lexical)
	for {
		release, err := s.acquire(ctx, keys)
		if err != nil {
			return nil, err
		}
		current := lockKeys(lexical)
		if slices.Equal(keys, current) {
			return release, nil
		}
		release()
		keys = current
	}
}

func lockKeys(lexical []string) []string {
	keys := resolvedKeys(lexical)
	if runtime.GOOS == "darwin" {
		// Default macOS volumes fold case. This only combines lock slots, not
		// path identities, even on a case-sensitive volume.
		for i := range keys {
			keys[i] = strings.ToLower(keys[i])
		}
		slices.Sort(keys)
		keys = slices.Compact(keys)
	}
	return keys
}

// Sibling files usually share a deep parent path. Resolve the parent just
// once per pass. Leaf symlinks and ambiguous paths still use full resolution.
// No filesystem result survives a lock wait.
type parentResolution struct{ dir, resolved string }

func (p *parentResolution) resolve(key string) string {
	info, err := os.Lstat(key)
	if err == nil && info.Mode()&os.ModeSymlink != 0 || err != nil && !errors.Is(err, os.ErrNotExist) {
		return resolvedPathKey(key)
	}
	dir := filepath.Dir(key)
	if p.dir != dir {
		p.dir = dir
		p.resolved = resolvedPathKey(dir)
	}
	if p.resolved == dir {
		return key
	}
	return filepath.Join(p.resolved, filepath.Base(key))
}

func resolvedKeys(lexical []string) []string {
	var parent parentResolution
	keys := make([]string, 0, 2*len(lexical))
	for _, key := range lexical {
		keys = append(keys, key)
		var entity string
		if len(lexical) > 1 && runtime.GOOS != "windows" {
			entity = parent.resolve(key)
		} else {
			entity = resolvedPathKey(key)
		}
		if entity != "" && entity != key {
			keys = append(keys, entity)
		}
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func (s *Set) acquire(ctx context.Context, keys []string) (func(), error) {
	if len(keys) == 0 {
		return func() {}, nil
	}

	s.mu.Lock()
	if s.entries == nil {
		s.entries = make(map[string]*pathLock)
	}
	entries := make([]*pathLock, len(keys))
	for i, key := range keys {
		entry := s.entries[key]
		if entry == nil {
			entry = &pathLock{token: make(chan struct{}, 1)}
			entry.token <- struct{}{}
			s.entries[key] = entry
		}
		entry.refs++
		entries[i] = entry
	}
	s.mu.Unlock()

	acquired := 0
	release := func() {
		for i := acquired - 1; i >= 0; i-- {
			entries[i].token <- struct{}{}
		}
		s.mu.Lock()
		for i, entry := range entries {
			entry.refs--
			if entry.refs == 0 {
				delete(s.entries, keys[i])
			}
		}
		s.mu.Unlock()
	}
	for _, entry := range entries {
		select {
		case <-entry.token:
			acquired++
		case <-ctx.Done():
			release()
			return nil, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			release()
			return nil, err
		}
	}
	return sync.OnceFunc(release), nil
}
