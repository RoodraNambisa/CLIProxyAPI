package watcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/diff"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

func (w *Watcher) addOrUpdateClientLocked(path string) {
	w.addOrUpdateClientWithPersistedHashLocked(path, "")
}

func (w *Watcher) addOrUpdateClientWithPersistedHashLocked(path, persistedHash string) {
	if info, errInfo := os.Lstat(path); errInfo == nil && info.Mode()&os.ModeSymlink != 0 {
		log.Warnf("ignoring symlink auth file: %s", filepath.Base(path))
		w.removeClientStateLocked(path, false)
		return
	}
	data, fileVersion, errRead := readAuthFileVersionUnderRoot(w.authRootDir(), path)
	if errRead != nil {
		if os.IsNotExist(errRead) {
			log.Debugf("ignoring auth file that disappeared before reading: %s", filepath.Base(path))
			return
		}
		log.Errorf("failed to read auth file %s: %v", filepath.Base(path), errRead)
		return
	}
	if len(data) == 0 {
		log.Debugf("ignoring empty auth file: %s", filepath.Base(path))
		return
	}

	curHash := fileVersion.hash
	normalized := w.normalizeAuthPath(path)
	if w.adoptManagerPersistedAuthFile(path, data, curHash) {
		return
	}

	// Parse new auth content for diff comparison
	var newAuth coreauth.Auth
	if errParse := json.Unmarshal(data, &newAuth); errParse != nil {
		log.Errorf("failed to parse auth file %s: %v", filepath.Base(path), errParse)
		return
	}

	w.clientsMutex.Lock()
	if w.config == nil {
		log.Error("config is nil, cannot add or update client")
		w.clientsMutex.Unlock()
		return
	}
	if w.fileAuthsByPath == nil {
		w.fileAuthsByPath = make(map[string]map[string]*coreauth.Auth)
	}
	if w.lastAuthHashes == nil {
		w.lastAuthHashes = make(map[string]string)
	}
	if w.retiredAuthPaths == nil {
		w.retiredAuthPaths = make(map[string]struct{})
	}
	if w.retiredDeletes == nil {
		w.retiredDeletes = make(map[string]uint64)
	}
	if w.retiredDeleteHashes == nil {
		w.retiredDeleteHashes = make(map[string]string)
	}
	if w.retiredDeleteStates == nil {
		w.retiredDeleteStates = make(map[string]*authfileguard.DeleteGeneration)
	}
	if expectedHash, tombstoned := w.retiredDeleteHashes[normalized]; tombstoned && (w.storePersister == nil || (expectedHash != "" && coreauth.SourceHashMatchesBytes(expectedHash, data))) {
		w.lastAuthHashes[normalized] = curHash
		delete(w.fileAuthsByPath, normalized)
		log.Debugf("auth file remains quarantined by deletion tombstone: %s", filepath.Base(path))
		w.clientsMutex.Unlock()
		return
	}
	if prev, ok := w.lastAuthHashes[normalized]; ok && prev == curHash {
		_, quarantined := w.retiredAuthPaths[normalized]
		_, persistencePending := w.retiredDeletes[normalized]
		if !quarantined || persistencePending || authfileguard.IsRetired(path) {
			log.Debugf("auth file unchanged (hash match), skipping reload: %s", filepath.Base(path))
			w.clientsMutex.Unlock()
			return
		}
	}

	// Get old auth for diff comparison
	cacheAuthContents := log.IsLevelEnabled(log.DebugLevel)
	var oldAuth *coreauth.Auth
	if cacheAuthContents && w.lastAuthContents != nil {
		oldAuth = w.lastAuthContents[normalized]
	}

	// Compute and log field changes
	if cacheAuthContents {
		if changes := diff.BuildAuthChangeDetails(oldAuth, &newAuth); len(changes) > 0 {
			log.Debugf("auth field changes for %s:", filepath.Base(path))
			for _, c := range changes {
				log.Debugf("  %s", c)
			}
		}
	}

	// Update caches
	w.lastAuthHashes[normalized] = curHash
	if cacheAuthContents {
		if w.lastAuthContents == nil {
			w.lastAuthContents = make(map[string]*coreauth.Auth)
		}
		w.lastAuthContents[normalized] = &newAuth
	}

	oldByID := make(map[string]*coreauth.Auth, len(w.fileAuthsByPath[normalized]))
	for id, a := range w.fileAuthsByPath[normalized] {
		oldByID[id] = a
	}

	if coreauth.IsRetiredGeminiCLIAuthFileData(data) {
		if _, created := authfileguard.MarkRetired(path); !created {
			authfileguard.NotifyRetiredFileChanged(path)
		}
		w.retiredAuthPaths[normalized] = struct{}{}
		delete(w.retiredDeletes, normalized)
	}
	retiredPath := authfileguard.IsRetired(path)
	if retiredPath {
		w.retiredAuthPaths[normalized] = struct{}{}
	}

	if retiredPath {
		delete(w.fileAuthsByPath, normalized)
		updates := w.computePerPathUpdatesLocked(oldByID, map[string]*coreauth.Auth{})
		w.clientsMutex.Unlock()
		coreauth.WarnRetiredGeminiCLIAuthIgnored()
		w.dispatchAuthUpdatesWithDependencyReconcile(updates)
		return
	}

	persistenceConfirmed := persistedHash != "" && persistedHash == curHash
	if w.storePersister == nil || persistenceConfirmed {
		delete(w.retiredAuthPaths, normalized)
		delete(w.retiredDeletes, normalized)
		sctx := &synthesizer.SynthesisContext{
			Config:      w.config,
			AuthDir:     w.authDir,
			Now:         time.Now(),
			IDGenerator: synthesizer.NewStableIDGenerator(),
		}
		newByID := authSliceToMap(synthesizer.SynthesizeAuthFile(sctx, path, data))
		if len(newByID) > 0 {
			w.fileAuthsByPath[normalized] = cloneAuthMap(newByID)
		} else {
			delete(w.fileAuthsByPath, normalized)
		}
		updates := w.computePerPathUpdatesLocked(oldByID, newByID)
		w.clientsMutex.Unlock()
		w.dispatchAuthUpdatesWithDependencyReconcile(updates)
		return
	}

	deleteState := w.retiredDeleteStates[normalized]
	if deleteState == nil {
		deleteState = authfileguard.NewDeleteGeneration(w.retiredDeleteHashes[normalized])
	}
	previousGeneration := w.retiredDeletes[normalized]
	if previousGeneration == 0 {
		previousGeneration = w.nextAuthPersistenceGenerationLocked(normalized)
	}
	w.clientsMutex.Unlock()
	deleteState.SetPersistHook(func(snapshot authfileguard.DeleteGenerationSnapshot) error {
		return w.persistAuthDeleteTombstoneSnapshot(path, snapshot)
	})
	if errTombstone := w.persistAuthDeleteGenerationTombstone(path, deleteState); errTombstone != nil {
		w.scheduleAuthPersistenceRetry(normalized, previousGeneration, 0, fmt.Errorf("persist auth replacement quarantine: %w", errTombstone), func(int) {
			unlockPath, errLock := w.lockAuthPersistencePath(path)
			if errLock != nil {
				return
			}
			defer unlockPath()
			w.addOrUpdateClientLocked(path)
		})
		return
	}
	w.clientsMutex.Lock()
	if w.retiredDeletes[normalized] != previousGeneration {
		w.clientsMutex.Unlock()
		return
	}
	persistenceGeneration := w.nextAuthPersistenceGenerationLocked(normalized)
	w.retiredDeleteStates[normalized] = deleteState
	delete(w.fileAuthsByPath, normalized)
	updates := w.computePerPathUpdatesLocked(oldByID, map[string]*coreauth.Auth{})
	w.clientsMutex.Unlock()

	w.dispatchAuthUpdatesWithDependencyReconcile(updates)
	started := w.persistAuthAsyncWithCompletionContext(fmt.Sprintf("Sync auth %s", filepath.Base(path)), func(ctx context.Context) context.Context {
		return authfileguard.WithExpectedPersistHash(ctx, fileVersion.hash)
	}, func(errPersist error) {
		w.completeAuthPersistenceAttempt(path, normalized, fileVersion, persistenceGeneration, 0, errPersist)
	}, path)
	if !started {
		w.completeAuthPersistenceAttemptLocked(path, normalized, fileVersion, persistenceGeneration, 0, errors.New("auth persistence was not started"))
	}
}

func (w *Watcher) completeAuthPersistence(path, normalized, expectedHash string, persistenceGeneration uint64, errPersist error) {
	w.completeAuthPersistenceAttempt(path, normalized, authFileVersion{hash: expectedHash}, persistenceGeneration, 0, errPersist)
}

func (w *Watcher) completeAuthPersistenceAttempt(path, normalized string, expectedVersion authFileVersion, persistenceGeneration uint64, attempt int, errPersist error) {
	unlockPath, errLock := w.lockAuthPersistencePath(path)
	if errLock != nil {
		return
	}
	defer unlockPath()
	w.completeAuthPersistenceAttemptLocked(path, normalized, expectedVersion, persistenceGeneration, attempt, errPersist)
}

// completeAuthPersistenceAttemptLocked also handles synchronous task rejection
// while the event handler still owns the path lock.
func (w *Watcher) completeAuthPersistenceAttemptLocked(path, normalized string, expectedVersion authFileVersion, persistenceGeneration uint64, attempt int, errPersist error) {
	w.clientsMutex.Lock()
	if w.retiredDeletes[normalized] != persistenceGeneration {
		w.clientsMutex.Unlock()
		return
	}
	if errPersist != nil {
		if errors.Is(errPersist, authfileguard.ErrPersistGenerationStale) {
			delete(w.retiredDeletes, normalized)
			w.clientsMutex.Unlock()
			w.addOrUpdateClientLocked(path)
			return
		}
		w.clientsMutex.Unlock()
		w.scheduleAuthPersistenceRetry(normalized, persistenceGeneration, attempt, errPersist, func(nextAttempt int) {
			started := w.persistAuthAsyncWithCompletionContext(fmt.Sprintf("Retry auth %s", filepath.Base(path)), func(ctx context.Context) context.Context {
				return authfileguard.WithExpectedPersistHash(ctx, expectedVersion.hash)
			}, func(errRetry error) {
				w.completeAuthPersistenceAttempt(path, normalized, expectedVersion, persistenceGeneration, nextAttempt, errRetry)
			}, path)
			if !started {
				w.completeAuthPersistenceAttempt(path, normalized, expectedVersion, persistenceGeneration, nextAttempt, errors.New("auth persistence retry was not started"))
			}
		})
		return
	}
	w.clientsMutex.Unlock()

	_, currentVersion, errRead := readAuthFileVersionUnderRoot(w.authRootDir(), path)
	versionMatches := errRead == nil && sameAuthFileVersion(expectedVersion, currentVersion)
	if !versionMatches || authfileguard.IsRetired(path) {
		w.clientsMutex.Lock()
		if w.retiredDeletes[normalized] == persistenceGeneration {
			delete(w.retiredDeletes, normalized)
		}
		w.clientsMutex.Unlock()
		if currentVersion.hash != "" && !authfileguard.IsRetired(path) {
			w.addOrUpdateClientLocked(path)
		}
		return
	}

	w.clientsMutex.Lock()
	if w.retiredDeletes[normalized] != persistenceGeneration {
		w.clientsMutex.Unlock()
		return
	}
	deleteGeneration := w.retiredDeleteStates[normalized]
	w.clientsMutex.Unlock()
	errTombstone := w.clearAuthDeleteTombstone(path, deleteGeneration)
	w.clientsMutex.Lock()
	if w.retiredDeletes[normalized] != persistenceGeneration {
		w.clientsMutex.Unlock()
		return
	}
	if errTombstone != nil {
		w.clientsMutex.Unlock()
		log.WithError(errTombstone).Warnf("auth persistence completed but deletion tombstone remains for %s", normalized)
		w.scheduleAuthPersistenceRetry(normalized, persistenceGeneration, attempt, errTombstone, func(nextAttempt int) {
			w.completeAuthPersistenceAttempt(path, normalized, expectedVersion, persistenceGeneration, nextAttempt, nil)
		})
		return
	}
	delete(w.retiredDeletes, normalized)
	delete(w.retiredAuthPaths, normalized)
	delete(w.retiredDeleteHashes, normalized)
	delete(w.retiredDeleteStates, normalized)
	delete(w.lastAuthHashes, normalized)
	w.clientsMutex.Unlock()

	w.addOrUpdateClientWithPersistedHashLocked(path, expectedVersion.hash)
}

func (w *Watcher) nextAuthPersistenceGenerationLocked(normalized string) uint64 {
	if w.retiredAuthPaths == nil {
		w.retiredAuthPaths = make(map[string]struct{})
	}
	if w.retiredDeletes == nil {
		w.retiredDeletes = make(map[string]uint64)
	}
	if w.retiredDeleteHashes == nil {
		w.retiredDeleteHashes = make(map[string]string)
	}
	if w.retiredDeleteStates == nil {
		w.retiredDeleteStates = make(map[string]*authfileguard.DeleteGeneration)
	}
	w.retiredAuthPaths[normalized] = struct{}{}
	w.retiredDeleteSeq++
	w.retiredDeletes[normalized] = w.retiredDeleteSeq
	return w.retiredDeleteSeq
}

func (w *Watcher) completeAuthRemoval(path, normalized string, persistenceGeneration uint64, errPersist error) {
	w.completeAuthRemovalAttempt(path, normalized, persistenceGeneration, nil, 0, errPersist)
}

func (w *Watcher) completeAuthRemovalAttempt(path, normalized string, persistenceGeneration uint64, deleteGeneration *authfileguard.DeleteGeneration, attempt int, errPersist error) {
	unlockPath, errLock := w.lockAuthPersistencePath(path)
	if errLock != nil {
		return
	}
	defer unlockPath()

	w.clientsMutex.Lock()
	if w.retiredDeletes[normalized] != persistenceGeneration {
		w.clientsMutex.Unlock()
		return
	}
	if deleteGeneration == nil {
		deleteGeneration = w.retiredDeleteStates[normalized]
	}
	if errPersist != nil {
		w.clientsMutex.Unlock()
		if errors.Is(errPersist, authfileguard.ErrDeleteGenerationUncertain) {
			log.WithError(errPersist).Warnf("auth removal remains quarantined for %s", normalized)
			return
		}
		w.scheduleAuthPersistenceRetry(normalized, persistenceGeneration, attempt, errPersist, func(nextAttempt int) {
			w.retryAuthRemovalPersistence(path, normalized, fmt.Sprintf("Retry removing auth %s", filepath.Base(path)), persistenceGeneration, deleteGeneration, nextAttempt, 0, false)
		})
		return
	}
	w.clientsMutex.Unlock()
	_, errInfo := os.Lstat(path)
	if errInfo == nil {
		w.addOrUpdateClientLocked(path)
		return
	}
	if !os.IsNotExist(errInfo) {
		w.scheduleAuthPersistenceRetry(normalized, persistenceGeneration, attempt, fmt.Errorf("inspect auth replacement: %w", errInfo), func(nextAttempt int) {
			w.completeAuthRemovalAttempt(path, normalized, persistenceGeneration, deleteGeneration, nextAttempt, nil)
		})
		return
	}
	errTombstone := w.clearAuthDeleteTombstone(path, deleteGeneration)
	w.clientsMutex.Lock()
	if w.retiredDeletes[normalized] != persistenceGeneration {
		w.clientsMutex.Unlock()
		return
	}
	if errTombstone != nil {
		w.clientsMutex.Unlock()
		log.WithError(errTombstone).Warnf("auth removal completed but deletion tombstone remains for %s", normalized)
		w.scheduleAuthPersistenceRetry(normalized, persistenceGeneration, attempt, errTombstone, func(nextAttempt int) {
			w.completeAuthRemovalAttempt(path, normalized, persistenceGeneration, deleteGeneration, nextAttempt, nil)
		})
		return
	}
	delete(w.retiredDeletes, normalized)
	delete(w.retiredDeleteHashes, normalized)
	delete(w.retiredDeleteStates, normalized)
	delete(w.retiredAuthPaths, normalized)
	w.clientsMutex.Unlock()
	authfileguard.ClearRetired(path)
}

func (w *Watcher) startAuthRemovalPersistence(path, normalized, message string, persistenceGeneration uint64, deleteGeneration *authfileguard.DeleteGeneration) {
	w.startAuthRemovalPersistenceAttemptLocked(path, normalized, message, persistenceGeneration, deleteGeneration, 0, 0, true)
}

func (w *Watcher) retryAuthRemovalPersistence(path, normalized, message string, persistenceGeneration uint64, deleteGeneration *authfileguard.DeleteGeneration, remoteAttempt, tombstoneAttempt int, allowIdentityBinding bool) {
	unlockPath, errLock := w.lockAuthPersistencePath(path)
	if errLock != nil {
		return
	}
	defer unlockPath()
	w.clientsMutex.RLock()
	current := w.retiredDeletes[normalized] == persistenceGeneration
	w.clientsMutex.RUnlock()
	if !current {
		return
	}
	w.startAuthRemovalPersistenceAttemptLocked(path, normalized, message, persistenceGeneration, deleteGeneration, remoteAttempt, tombstoneAttempt, allowIdentityBinding)
}
