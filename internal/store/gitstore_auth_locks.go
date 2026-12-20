package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

func gitAuthPersistenceLockTargets(root *os.Root, repoDir string, relativePaths []string) ([]string, []string, error) {
	if root == nil {
		return nil, nil, errors.New("git token store: auth root is nil")
	}
	pathsByIdentity := make(map[string]string, len(relativePaths))
	targetsByIdentity := make(map[string]string, len(relativePaths))
	for _, relativePath := range relativePaths {
		targetPath := filepath.FromSlash(relativePath)
		path := filepath.Join(repoDir, targetPath)
		pathIdentity := authfileguard.PathIdentity(path)
		if pathIdentity == "" {
			return nil, nil, fmt.Errorf("git token store: empty auth path identity for %q", relativePath)
		}
		if _, exists := pathsByIdentity[pathIdentity]; !exists {
			pathsByIdentity[pathIdentity] = path
		}
		targetIdentity, errIdentity := authfileguard.RootTargetLockIdentity(root, targetPath)
		if errIdentity != nil {
			return nil, nil, fmt.Errorf("git token store: resolve persistent auth target identity: %w", errIdentity)
		}
		if _, exists := targetsByIdentity[targetIdentity]; !exists {
			targetsByIdentity[targetIdentity] = targetPath
		}
	}
	return sortedGitLockTargets(pathsByIdentity), sortedGitLockTargets(targetsByIdentity), nil
}

func sortedGitLockTargets(byIdentity map[string]string) []string {
	paths := make([]string, 0, len(byIdentity))
	for _, id := range slices.Sorted(maps.Keys(byIdentity)) {
		paths = append(paths, byIdentity[id])
	}
	return paths
}

// The caller holds the auth root mutation lock. Take all process locks before
// any persistent target locks, in identity order. An error owns its cleanup.
func lockGitAuthFiles(ctx context.Context, root *os.Root, paths, targets []string) (func() error, error) {
	pathUnlocks := make([]func(), 0, len(paths))
	targetUnlocks := make([]func() error, 0, len(targets))
	release := func() error {
		var errRelease error
		for i := len(targetUnlocks) - 1; i >= 0; i-- {
			errRelease = errors.Join(errRelease, targetUnlocks[i]())
		}
		for i := len(pathUnlocks) - 1; i >= 0; i-- {
			pathUnlocks[i]()
		}
		return errRelease
	}
	for _, path := range paths {
		unlock, errPath := authfileguard.LockContext(ctx, path)
		if errPath != nil {
			return nil, errors.Join(fmt.Errorf("git token store: lock auth path for persistence: %w", errPath), release())
		}
		pathUnlocks = append(pathUnlocks, unlock)
	}
	for _, target := range targets {
		if errMkdir := mkdirAuthDirectoriesAtRoot(root, filepath.Dir(target), 0o700); errMkdir != nil {
			return nil, errors.Join(fmt.Errorf("git token store: create auth target parent for persistence: %w", errMkdir), release())
		}
		unlock, errTarget := authfileguard.LockRootTargetContext(ctx, root, target)
		if errTarget != nil {
			return nil, errors.Join(fmt.Errorf("git token store: lock persistent auth target for persistence: %w", errTarget), release())
		}
		targetUnlocks = append(targetUnlocks, unlock)
	}
	return release, nil
}
