package watcher

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

func (w *Watcher) startAuthRemovalPersistenceAttemptLocked(path, normalized, message string, persistenceGeneration uint64, deleteGeneration *authfileguard.DeleteGeneration, remoteAttempt, tombstoneAttempt int, allowIdentityBinding bool) {
	if deleteGeneration == nil {
		deleteGeneration = authfileguard.NewDeleteGeneration("")
	}
	deleteGeneration.SetPersistHook(func(snapshot authfileguard.DeleteGenerationSnapshot) error {
		return w.persistAuthDeleteTombstoneSnapshot(path, snapshot)
	})
	if errTombstone := w.persistAuthDeleteGenerationTombstone(path, deleteGeneration); errTombstone != nil {
		w.scheduleAuthPersistenceRetry(normalized, persistenceGeneration, tombstoneAttempt, fmt.Errorf("persist auth removal quarantine: %w", errTombstone), func(nextTombstoneAttempt int) {
			w.retryAuthRemovalPersistence(path, normalized, message, persistenceGeneration, deleteGeneration, remoteAttempt, nextTombstoneAttempt, allowIdentityBinding)
		})
		return
	}
	started := w.persistAuthAsyncWithCompletionContext(message, func(ctx context.Context) context.Context {
		ctx = authfileguard.WithDeleteGeneration(ctx, deleteGeneration)
		ctx = authfileguard.WithDeleteAttempt(ctx, remoteAttempt)
		if allowIdentityBinding {
			ctx = authfileguard.WithDeleteIdentityBinding(ctx)
		}
		return ctx
	}, func(errPersist error) {
		w.completeAuthRemovalAttempt(path, normalized, persistenceGeneration, deleteGeneration, remoteAttempt, errPersist)
	}, path)
	if !started {
		w.startAuthPersistenceTask(func(context.Context) {
			w.completeAuthRemovalAttempt(path, normalized, persistenceGeneration, deleteGeneration, remoteAttempt, errors.New("auth persistence was not started"))
		})
	}
}

func (w *Watcher) startRetiredAuthRemovalPersistence(path, normalized, message string, persistenceGeneration uint64, deleteGeneration *authfileguard.DeleteGeneration, retiredSnapshot authfileguard.RetiredSnapshot) {
	w.startRetiredAuthRemovalPersistenceAttemptLocked(path, normalized, message, persistenceGeneration, deleteGeneration, retiredSnapshot, 0, 0)
}

func (w *Watcher) retryRetiredAuthRemovalPersistence(path, normalized, message string, persistenceGeneration uint64, deleteGeneration *authfileguard.DeleteGeneration, retiredSnapshot authfileguard.RetiredSnapshot, remoteAttempt, tombstoneAttempt int) {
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
	w.startRetiredAuthRemovalPersistenceAttemptLocked(path, normalized, message, persistenceGeneration, deleteGeneration, retiredSnapshot, remoteAttempt, tombstoneAttempt)
}

func (w *Watcher) startRetiredAuthRemovalPersistenceAttemptLocked(path, normalized, message string, persistenceGeneration uint64, deleteGeneration *authfileguard.DeleteGeneration, retiredSnapshot authfileguard.RetiredSnapshot, remoteAttempt, tombstoneAttempt int) {
	if deleteGeneration == nil {
		deleteGeneration = authfileguard.NewDeleteGeneration("")
	}
	deleteGeneration.SetPersistHook(func(snapshot authfileguard.DeleteGenerationSnapshot) error {
		return w.persistAuthDeleteTombstoneSnapshot(path, snapshot)
	})
	if errTombstone := w.persistAuthDeleteGenerationTombstone(path, deleteGeneration); errTombstone != nil {
		w.scheduleAuthPersistenceRetry(normalized, persistenceGeneration, tombstoneAttempt, fmt.Errorf("persist retired auth removal quarantine: %w", errTombstone), func(nextTombstoneAttempt int) {
			w.retryRetiredAuthRemovalPersistence(path, normalized, message, persistenceGeneration, deleteGeneration, retiredSnapshot, remoteAttempt, nextTombstoneAttempt)
		})
		return
	}
	started := w.deleteRetiredAuthAsyncWithCompletion(path, message, deleteGeneration, remoteAttempt, func(errPersist error) {
		w.completeRetiredDeleteAttempt(path, normalized, persistenceGeneration, deleteGeneration, retiredSnapshot, remoteAttempt, errPersist)
	})
	if !started {
		w.startAuthPersistenceTask(func(context.Context) {
			w.completeRetiredDeleteAttempt(path, normalized, persistenceGeneration, deleteGeneration, retiredSnapshot, remoteAttempt, errors.New("auth persistence was not started"))
		})
	}
}

func (w *Watcher) removeClient(path string) {
	w.removeClientState(path, true)
}

func (w *Watcher) removeClientState(path string, persist bool) {
	unlockPath := authfileguard.Lock(path)
	defer unlockPath()
	w.removeClientStateLocked(path, persist)
}

func (w *Watcher) removeClientStateLocked(path string, persist bool) {
	normalized := w.normalizeAuthPath(path)
	authfileguard.ClearManagerPersistedGeneration(path)
	retiredPath := authfileguard.IsRetired(path)
	retiredSnapshot := authfileguard.CaptureRetired(path)

	w.clientsMutex.Lock()
	oldByID := make(map[string]*coreauth.Auth, len(w.fileAuthsByPath[normalized]))
	for id, a := range w.fileAuthsByPath[normalized] {
		oldByID[id] = a
	}
	expectedHash := authDeleteExpectedHash(w.lastAuthHashes[normalized], oldByID)
	deleteGeneration := authfileguard.NewDeleteGeneration(expectedHash)
	delete(w.lastAuthHashes, normalized)
	delete(w.lastAuthContents, normalized)
	delete(w.fileAuthsByPath, normalized)

	persistenceGeneration := uint64(0)
	deferPersistence := persist && w.storePersister != nil
	_, tombstoned := w.retiredDeleteHashes[normalized]
	_, persistencePending := w.retiredDeletes[normalized]
	preserveQuarantine := !persist && (tombstoned || persistencePending)
	if deferPersistence {
		persistenceGeneration = w.nextAuthPersistenceGenerationLocked(normalized)
		w.retiredDeleteHashes[normalized] = normalizeAuthDeleteExpectedHash(deleteGeneration.ExpectedHash())
		w.retiredDeleteStates[normalized] = deleteGeneration
	} else if !preserveQuarantine {
		delete(w.retiredDeletes, normalized)
		delete(w.retiredDeleteHashes, normalized)
		delete(w.retiredDeleteStates, normalized)
		if persist || !retiredPath {
			delete(w.retiredAuthPaths, normalized)
		}
	}

	updates := w.computePerPathUpdatesLocked(oldByID, map[string]*coreauth.Auth{})
	w.clientsMutex.Unlock()

	if persist && !deferPersistence && retiredPath {
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	}
	w.dispatchAuthUpdatesWithDependencyReconcile(updates)
	if !deferPersistence {
		return
	}

	message := fmt.Sprintf("Remove auth %s", filepath.Base(path))
	if retiredPath {
		w.startRetiredAuthRemovalPersistence(path, normalized, message, persistenceGeneration, deleteGeneration, retiredSnapshot)
	} else {
		w.startAuthRemovalPersistence(path, normalized, message, persistenceGeneration, deleteGeneration)
	}
}

func authDeleteExpectedHash(rawHash string, auths map[string]*coreauth.Auth) string {
	canonicalHash := ""
	for _, auth := range auths {
		if auth == nil || auth.Attributes == nil {
			continue
		}
		hash := normalizeAuthDeleteExpectedHash(auth.Attributes[coreauth.SourceHashAttributeKey])
		if hash == "" {
			continue
		}
		if canonicalHash != "" && canonicalHash != hash {
			return normalizeAuthDeleteExpectedHash(rawHash)
		}
		canonicalHash = hash
	}
	if canonicalHash != "" {
		return canonicalHash
	}
	return normalizeAuthDeleteExpectedHash(rawHash)
}

func (w *Watcher) requiresRetiredAuthDeletion(path string) bool {
	if w == nil || !authfileguard.IsRetired(path) {
		return false
	}
	data, errRead := readAuthFileUnderRoot(w.authRootDir(), path)
	if errRead != nil || len(data) == 0 || coreauth.IsRetiredGeminiCLIAuthFileData(data) {
		return false
	}
	sctx := &synthesizer.SynthesisContext{
		Config:      w.config,
		AuthDir:     w.authDir,
		Now:         time.Now(),
		IDGenerator: synthesizer.NewStableIDGenerator(),
	}
	return len(synthesizer.SynthesizeAuthFile(sctx, path, data)) > 0
}

func (w *Watcher) finalizeRetiredAuthReplacementLocked(path string) bool {
	if !w.requiresRetiredAuthDeletion(path) {
		return false
	}
	normalized := w.normalizeAuthPath(path)
	w.clientsMutex.RLock()
	_, pending := w.retiredDeletes[normalized]
	w.clientsMutex.RUnlock()
	if !pending {
		w.removeClientStateLocked(path, true)
	}
	return true
}

func (w *Watcher) deleteRetiredAuthAsyncWithCompletion(path, message string, deleteGeneration *authfileguard.DeleteGeneration, deleteAttempt int, complete func(error)) bool {
	if w == nil || w.storePersister == nil || strings.TrimSpace(path) == "" {
		return false
	}
	authDir := w.authRootDir()
	var finalize func(context.Context) error
	if finalizer, ok := w.storePersister.(authDeleteAtBaseDirFinalizer); ok && finalizer != nil {
		relativePath, errRel := filepath.Rel(authDir, path)
		if errRel != nil || relativePath == "." || relativePath == ".." || strings.HasPrefix(relativePath, ".."+string(filepath.Separator)) {
			return false
		}
		finalize = func(ctx context.Context) error {
			return finalizer.FinalizeAuthFileDeletionAtBaseDir(ctx, authDir, relativePath)
		}
	} else if finalizer, ok := w.storePersister.(authDeleteFinalizer); ok && finalizer != nil {
		relativePath, errRel := filepath.Rel(authDir, path)
		if errRel != nil || relativePath == "." || relativePath == ".." || strings.HasPrefix(relativePath, ".."+string(filepath.Separator)) {
			return false
		}
		finalize = func(ctx context.Context) error {
			return finalizer.FinalizeAuthFileDeletion(ctx, relativePath)
		}
	} else {
		if _, errInfo := os.Lstat(path); errInfo == nil || !os.IsNotExist(errInfo) {
			return false
		}
		finalize = func(ctx context.Context) error {
			return w.storePersister.PersistAuthFiles(ctx, message, path)
		}
	}
	return w.startAuthPersistenceTask(func(ctx context.Context) {
		ctx = authfileguard.WithDeleteGeneration(ctx, deleteGeneration)
		ctx = authfileguard.WithDeleteAttempt(ctx, deleteAttempt)
		if deleteAttempt == 0 {
			ctx = authfileguard.WithDeleteIdentityBinding(ctx)
		}
		errDelete := finalize(ctx)
		if errDelete != nil {
			log.Errorf("failed to delete retired auth: %v", errDelete)
		}
		if complete != nil {
			complete(errDelete)
		}
	})
}

func (w *Watcher) completeRetiredDelete(path, normalized string, deleteSeq uint64, retiredSnapshot authfileguard.RetiredSnapshot, errPersist error) {
	w.clientsMutex.RLock()
	expectedHash := w.retiredDeleteHashes[normalized]
	deleteGeneration := w.retiredDeleteStates[normalized]
	w.clientsMutex.RUnlock()
	if deleteGeneration == nil {
		deleteGeneration = authfileguard.NewDeleteGeneration(expectedHash)
	}
	w.completeRetiredDeleteAttempt(path, normalized, deleteSeq, deleteGeneration, retiredSnapshot, 0, errPersist)
}

func (w *Watcher) completeRetiredDeleteAttempt(path, normalized string, deleteSeq uint64, deleteGeneration *authfileguard.DeleteGeneration, retiredSnapshot authfileguard.RetiredSnapshot, attempt int, errPersist error) {
	if outcome, ok := coreauth.DeleteOutcomeFromError(errPersist); ok && outcome == coreauth.DeleteOutcomeCommitted {
		errPersist = nil
	}
	unlockPath, errLock := w.lockAuthPersistencePath(path)
	if errLock != nil {
		return
	}
	defer unlockPath()
	w.clientsMutex.Lock()
	if w.retiredDeletes[normalized] != deleteSeq {
		w.clientsMutex.Unlock()
		return
	}
	if errPersist != nil {
		w.clientsMutex.Unlock()
		if errors.Is(errPersist, authfileguard.ErrDeleteGenerationUncertain) {
			log.WithError(errPersist).Warnf("retired auth removal remains quarantined for %s", normalized)
			return
		}
		w.scheduleAuthPersistenceRetry(normalized, deleteSeq, attempt, errPersist, func(nextAttempt int) {
			w.retryRetiredAuthRemovalPersistence(path, normalized, fmt.Sprintf("Retry removing retired auth %s", filepath.Base(path)), deleteSeq, deleteGeneration, retiredSnapshot, nextAttempt, 0)
		})
		return
	}
	_, errInfo := os.Lstat(path)
	if errInfo == nil {
		delete(w.retiredDeletes, normalized)
		delete(w.lastAuthHashes, normalized)
		authfileguard.ClearRetiredSnapshot(retiredSnapshot)
		w.clientsMutex.Unlock()
		w.addOrUpdateClientLocked(path)
		return
	}
	if !os.IsNotExist(errInfo) {
		w.clientsMutex.Unlock()
		w.scheduleAuthPersistenceRetry(normalized, deleteSeq, attempt, fmt.Errorf("inspect retired auth replacement: %w", errInfo), func(nextAttempt int) {
			w.completeRetiredDeleteAttempt(path, normalized, deleteSeq, deleteGeneration, retiredSnapshot, nextAttempt, nil)
		})
		return
	}
	w.clientsMutex.Unlock()
	errTombstone := w.clearAuthDeleteTombstone(path, deleteGeneration)
	w.clientsMutex.Lock()
	if w.retiredDeletes[normalized] != deleteSeq {
		w.clientsMutex.Unlock()
		return
	}
	if errTombstone != nil {
		w.clientsMutex.Unlock()
		log.WithError(errTombstone).Warnf("retired auth removal completed but deletion tombstone remains for %s", normalized)
		w.scheduleAuthPersistenceRetry(normalized, deleteSeq, attempt, errTombstone, func(nextAttempt int) {
			w.completeRetiredDeleteAttempt(path, normalized, deleteSeq, deleteGeneration, retiredSnapshot, nextAttempt, nil)
		})
		return
	}
	delete(w.retiredDeletes, normalized)
	delete(w.retiredDeleteHashes, normalized)
	delete(w.retiredDeleteStates, normalized)
	delete(w.retiredAuthPaths, normalized)
	delete(w.lastAuthHashes, normalized)
	authfileguard.ClearRetiredSnapshot(retiredSnapshot)
	w.clientsMutex.Unlock()
}

func (w *Watcher) scheduleAuthPersistenceRetry(normalized string, generation uint64, attempt int, errPersist error, retry func(int)) {
	if w == nil || retry == nil || w.stopped.Load() {
		return
	}
	nextAttempt := attempt + 1
	baseDelay := w.authRetryBase
	if baseDelay <= 0 {
		baseDelay = authPersistenceRetryBase
	}
	delay := baseDelay << min(nextAttempt-1, 7)
	log.WithError(errPersist).Warnf("auth persistence failed for %s; retrying in %s", normalized, delay)
	ready := make(chan struct{})
	var timer *time.Timer
	w.authRetryMu.Lock()
	if w.stopped.Load() {
		w.authRetryMu.Unlock()
		return
	}
	if w.authRetryTimers == nil {
		w.authRetryTimers = make(map[*time.Timer]struct{})
	}
	w.authRetryWG.Add(1)
	timer = time.AfterFunc(delay, func() {
		<-ready
		w.authRetryMu.Lock()
		delete(w.authRetryTimers, timer)
		w.authRetryMu.Unlock()
		defer w.authRetryWG.Done()
		if w.stopped.Load() {
			return
		}
		w.clientsMutex.RLock()
		current := w.retiredDeletes[normalized] == generation
		w.clientsMutex.RUnlock()
		if current {
			retry(nextAttempt)
		}
	})
	w.authRetryTimers[timer] = struct{}{}
	close(ready)
	w.authRetryMu.Unlock()
}

func (w *Watcher) stopAuthPersistenceRetryTimers() {
	if w == nil {
		return
	}
	// A running retry may be waiting for a path held by persistence work.
	// Cancel both before waiting for callbacks, not after that wait.
	w.cancelAuthPersistenceTasks()
	w.authRetryMu.Lock()
	for timer := range w.authRetryTimers {
		if timer.Stop() {
			delete(w.authRetryTimers, timer)
			w.authRetryWG.Done()
		}
	}
	w.authRetryMu.Unlock()
	w.authRetryWG.Wait()
}

func (w *Watcher) lockAuthPersistencePath(path string) (func(), error) {
	w.authWorkMu.Lock()
	if w.stopped.Load() {
		w.authWorkMu.Unlock()
		return nil, context.Canceled
	}
	if w.authWorkContext == nil {
		w.authWorkContext, w.authWorkCancel = context.WithCancel(context.Background())
	}
	ctx := w.authWorkContext
	w.authWorkMu.Unlock()
	return authfileguard.LockContext(ctx, path)
}

func (w *Watcher) startAuthPersistenceTask(task func(context.Context)) bool {
	if w == nil || task == nil {
		return false
	}
	w.authWorkMu.Lock()
	if w.stopped.Load() {
		w.authWorkMu.Unlock()
		return false
	}
	if w.authWorkContext == nil {
		w.authWorkContext, w.authWorkCancel = context.WithCancel(context.Background())
	}
	ctx := w.authWorkContext
	w.authWorkWG.Add(1)
	w.authWorkMu.Unlock()
	go func() {
		defer w.authWorkWG.Done()
		task(ctx)
	}()
	return true
}

func (w *Watcher) cancelAuthPersistenceTasks() {
	if w == nil {
		return
	}
	w.authWorkMu.Lock()
	cancel := w.authWorkCancel
	w.authWorkCancel = nil
	w.authWorkMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (w *Watcher) stopAuthPersistenceTasks() {
	if w == nil {
		return
	}
	w.cancelAuthPersistenceTasks()
	done := make(chan struct{})
	go func() {
		w.authWorkWG.Wait()
		close(done)
	}()
	wait := authPersistenceShutdownWait
	if wait <= 0 {
		wait = 5 * time.Second
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		log.Warnf("auth persistence tasks did not stop within %s", wait)
	}
}
