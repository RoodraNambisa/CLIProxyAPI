// events.go implements fsnotify event handling for config and auth file changes.
// It normalizes paths, debounces noisy events, and triggers reload/update logic.
package watcher

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	log "github.com/sirupsen/logrus"
)

func matchProvider(provider string, targets []string) (string, bool) {
	p := strings.ToLower(strings.TrimSpace(provider))
	for _, t := range targets {
		if strings.EqualFold(p, strings.TrimSpace(t)) {
			return p, true
		}
	}
	return p, false
}

func (w *Watcher) start(ctx context.Context) (err error) {
	w.eventMu.Lock()
	defer w.eventMu.Unlock()
	addedPaths := make([]string, 0, 2)
	defer func() {
		if err == nil || len(addedPaths) == 0 {
			return
		}
		for index := len(addedPaths) - 1; index >= 0; index-- {
			if errRemove := w.watcher.Remove(addedPaths[index]); errRemove != nil {
				err = errors.Join(err, fmt.Errorf("remove partial watcher registration %s: %w", addedPaths[index], errRemove))
			}
		}
		w.eventPathsAdded = false
	}()
	if ctx == nil {
		return fmt.Errorf("watcher context is nil")
	}
	if w.stopped.Load() {
		return fmt.Errorf("watcher is stopped")
	}
	if w.eventCancel != nil {
		return fmt.Errorf("watcher event loop is already running")
	}
	if !w.eventPathsAdded {
		if errAddConfig := w.watcher.Add(w.configPath); errAddConfig != nil {
			log.Errorf("failed to watch config file %s: %v", w.configPath, errAddConfig)
			return errAddConfig
		}
		addedPaths = append(addedPaths, w.configPath)
		log.Debugf("watching config file: %s", w.configPath)
		if errAddAuthDir := w.watcher.Add(w.authDir); errAddAuthDir != nil {
			log.Errorf("failed to watch auth directory %s: %v", w.authDir, errAddAuthDir)
			return errAddAuthDir
		}
		addedPaths = append(addedPaths, w.authDir)
		w.eventPathsAdded = true
		log.Debugf("watching auth directory: %s", w.authDir)
	}
	if !w.eventInitialized {
		if errLoad := w.loadAuthDeleteTombstones(); errLoad != nil {
			return fmt.Errorf("load auth deletion tombstones: %w", errLoad)
		}
		w.resumeAuthDeleteTombstones()
		w.eventInitialized = true
	}
	eventCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	w.eventCancel = cancel
	w.eventDone = done
	w.initialSyncMu.Lock()
	w.initialSyncDrain = make(chan chan struct{})
	w.initialSyncMu.Unlock()
	w.beginInitialSyncEventBuffer()
	go func() {
		w.processEvents(eventCtx)
		w.eventMu.Lock()
		if w.eventDone == done {
			w.eventCancel = nil
			w.eventDone = nil
		}
		w.eventMu.Unlock()
		close(done)
	}()

	syncStarted := time.Now()
	reloadStats := w.reloadClientsWithOptions(true, nil, false, true, true)
	replayedEvents := w.replayInitialSyncEvents(ctx)
	if errContext := ctx.Err(); errContext != nil {
		return errContext
	}
	w.persistInitialConfigMigration()
	log.WithFields(log.Fields{
		"scanned":            reloadStats.scan.scanned,
		"readable":           reloadStats.scan.readable,
		"unchanged":          reloadStats.updates.unchanged,
		"added":              reloadStats.updates.added,
		"modified":           reloadStats.updates.modified,
		"deleted":            reloadStats.updates.deleted,
		"skipped":            reloadStats.scan.skipped,
		"replayed_events":    replayedEvents,
		"scan_duration":      reloadStats.scanDuration,
		"reconcile_duration": reloadStats.reconcileDuration,
		"total_duration":     time.Since(syncStarted),
	}).Info("watcher initial sync complete; routing bootstrap remains in progress")
	return nil
}

func (w *Watcher) stopEventLoop() {
	if w == nil {
		return
	}
	w.initialSyncMu.Lock()
	w.initialSyncActive = false
	w.initialSyncConfig = false
	w.initialSyncAuthPaths = nil
	w.initialSyncDrain = nil
	w.initialSyncMu.Unlock()
	w.eventMu.Lock()
	w.stopped.Store(true)
	cancel := w.eventCancel
	done := w.eventDone
	w.eventCancel = nil
	w.eventDone = nil
	w.eventMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

func (w *Watcher) processEvents(ctx context.Context) {
	w.initialSyncMu.Lock()
	initialSyncDrain := w.initialSyncDrain
	w.initialSyncMu.Unlock()
	for {
		select {
		case <-ctx.Done():
			return
		case drained := <-initialSyncDrain:
			w.drainPendingEvents(ctx)
			close(drained)
		case event, ok := <-w.watcher.Events:
			if !ok {
				return
			}
			w.handleEventContext(ctx, event)
		case errWatch, ok := <-w.watcher.Errors:
			if !ok {
				return
			}
			log.Errorf("file watcher error: %v", errWatch)
		}
	}
}

func (w *Watcher) drainPendingEvents(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-w.watcher.Events:
			if !ok {
				return
			}
			w.handleEventContext(ctx, event)
		case errWatch, ok := <-w.watcher.Errors:
			if !ok {
				return
			}
			log.Errorf("file watcher error: %v", errWatch)
		default:
			return
		}
	}
}

func (w *Watcher) handleEvent(event fsnotify.Event) {
	w.handleEventContext(context.Background(), event)
}

func (w *Watcher) handleEventContext(ctx context.Context, event fsnotify.Event) {
	if ctx.Err() != nil {
		return
	}
	// Filter only relevant events: config file or auth-dir JSON files.
	configOps := fsnotify.Write | fsnotify.Create | fsnotify.Rename
	normalizedName := w.normalizeAuthPath(event.Name)
	normalizedConfigPath := w.normalizeAuthPath(w.configPath)
	normalizedAuthDir := w.normalizeAuthPath(w.authDir)
	isConfigEvent := normalizedName == normalizedConfigPath && event.Op&configOps != 0
	authOps := fsnotify.Create | fsnotify.Write | fsnotify.Remove | fsnotify.Rename
	isAuthJSON := filepath.Dir(normalizedName) == normalizedAuthDir && strings.HasSuffix(normalizedName, ".json") && event.Op&authOps != 0
	if !isConfigEvent && !isAuthJSON {
		// Ignore unrelated files (e.g., cookie snapshots *.cookie) and other noise.
		return
	}
	if w.bufferInitialSyncEvent(event, isConfigEvent, isAuthJSON) {
		return
	}

	now := time.Now()
	log.Debugf("file system event detected: %s %s", event.Op.String(), event.Name)

	// Handle config file changes
	if isConfigEvent {
		log.Debugf("config file change details - operation: %s, timestamp: %s", event.Op.String(), now.Format("2006-01-02 15:04:05.000"))
		w.scheduleConfigReload()
		return
	}
	removal := event.Op&(fsnotify.Remove|fsnotify.Rename) != 0
	if removal {
		if w.shouldDebounceRemove(normalizedName, now) {
			log.Debugf("debouncing remove event for %s", filepath.Base(event.Name))
			return
		}
		// Give external, non-atomic replacements a short grace period without
		// holding the save lock. Existing atomic replacements need no delay.
		if _, errInfo := os.Lstat(event.Name); os.IsNotExist(errInfo) {
			timer := time.NewTimer(replaceCheckDelay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				w.clearRemoveDebounce(normalizedName)
				return
			}
		}
	}

	// Events describe past changes, not the current filesystem state. Inspect
	// and apply under the same path lock as saves; never delete based on a
	// missing-path observation made before waiting for an in-flight save.
	unlockPath, errLock := authfileguard.LockContext(ctx, event.Name)
	if errLock != nil {
		if removal {
			w.clearRemoveDebounce(normalizedName)
		}
		return
	}
	defer unlockPath()
	info, errInfo := os.Lstat(event.Name)
	if errInfo != nil {
		if !os.IsNotExist(errInfo) {
			w.clearRemoveDebounce(normalizedName)
			log.Warnf("failed to inspect auth file %s; keeping current credential: %v", filepath.Base(event.Name), errInfo)
			return
		}
		if !removal {
			log.Debugf("ignoring stale auth file event (%s): %s no longer exists", event.Op.String(), filepath.Base(event.Name))
			return
		}
		if !w.isKnownAuthFile(event.Name) {
			log.Debugf("ignoring remove for unknown auth file: %s", filepath.Base(event.Name))
			return
		}
		log.Infof("auth file changed (%s): %s, processing incrementally", event.Op.String(), filepath.Base(event.Name))
		w.removeClientStateLocked(event.Name, true)
		return
	}
	w.clearRemoveDebounce(normalizedName)
	if info.Mode()&os.ModeSymlink != 0 {
		log.Warnf("ignoring symlink auth file event: %s", filepath.Base(event.Name))
		w.removeClientStateLocked(event.Name, false)
		return
	}
	if w.finalizeRetiredAuthReplacementLocked(event.Name) {
		log.Infof("auth file changed (%s): %s, finalizing retired deletion before replacement", event.Op.String(), filepath.Base(event.Name))
		if !w.requiresRetiredAuthDeletion(event.Name) {
			w.addOrUpdateClientLocked(event.Name)
		}
		return
	}
	if unchanged, errSame := w.authFileUnchangedLocked(event.Name); errSame == nil && unchanged {
		log.Debugf("auth file unchanged (hash match), skipping reload: %s", filepath.Base(event.Name))
		return
	}
	log.Infof("auth file changed (%s): %s, processing incrementally", event.Op.String(), filepath.Base(event.Name))
	w.addOrUpdateClientLocked(event.Name)
}

func (w *Watcher) beginInitialSyncEventBuffer() {
	w.initialSyncMu.Lock()
	w.initialSyncActive = true
	w.initialSyncConfig = false
	w.initialSyncAuthPaths = make(map[string]string)
	w.initialSyncMu.Unlock()
}

func (w *Watcher) bufferInitialSyncEvent(event fsnotify.Event, isConfigEvent, isAuthEvent bool) bool {
	w.initialSyncMu.Lock()
	defer w.initialSyncMu.Unlock()
	if !w.initialSyncActive {
		return false
	}
	if isConfigEvent {
		w.initialSyncConfig = true
	}
	if isAuthEvent {
		normalized := w.normalizeAuthPath(event.Name)
		if normalized != "" {
			w.initialSyncAuthPaths[normalized] = event.Name
		}
	}
	return true
}

func (w *Watcher) replayInitialSyncEvents(ctx context.Context) int {
	if ctx == nil {
		ctx = context.Background()
	}
	replayed := 0
	for {
		if ctx.Err() != nil || !w.drainInitialSyncEventLoop(ctx) {
			w.initialSyncMu.Lock()
			w.initialSyncActive = false
			w.initialSyncConfig = false
			w.initialSyncAuthPaths = nil
			w.initialSyncMu.Unlock()
			return replayed
		}
		w.initialSyncMu.Lock()
		if !w.initialSyncConfig && len(w.initialSyncAuthPaths) == 0 {
			w.initialSyncActive = false
			w.initialSyncAuthPaths = nil
			w.initialSyncMu.Unlock()
			return replayed
		}
		configPending := w.initialSyncConfig
		w.initialSyncConfig = false
		paths := make([]string, 0, len(w.initialSyncAuthPaths))
		for _, path := range w.initialSyncAuthPaths {
			paths = append(paths, path)
		}
		w.initialSyncAuthPaths = make(map[string]string)
		w.initialSyncMu.Unlock()

		if configPending {
			w.stopConfigReloadTimer()
			w.reloadConfigIfChanged()
			replayed++
		}
		sort.Strings(paths)
		for _, path := range paths {
			w.replayInitialSyncAuthPathContext(ctx, path)
			if ctx.Err() != nil {
				break
			}
			replayed++
		}
	}
}

func (w *Watcher) drainInitialSyncEventLoop(ctx context.Context) bool {
	w.initialSyncMu.Lock()
	drainRequests := w.initialSyncDrain
	w.initialSyncMu.Unlock()
	if drainRequests == nil {
		return true
	}
	drained := make(chan struct{})
	select {
	case drainRequests <- drained:
	case <-ctx.Done():
		return false
	}
	select {
	case <-drained:
		return true
	case <-ctx.Done():
		return false
	}
}

func (w *Watcher) replayInitialSyncAuthPath(path string) {
	w.replayInitialSyncAuthPathContext(context.Background(), path)
}

func (w *Watcher) replayInitialSyncAuthPathContext(ctx context.Context, path string) {
	unlockPath, errLock := authfileguard.LockContext(ctx, path)
	if errLock != nil {
		return
	}
	defer unlockPath()
	info, errInfo := os.Lstat(path)
	if errInfo == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			w.removeClientStateLocked(path, false)
			return
		}
		if info.Mode().IsRegular() {
			w.addOrUpdateClientLocked(path)
		}
		return
	}
	if os.IsNotExist(errInfo) && w.isTrackedAuthFile(path) {
		w.removeClientStateLocked(path, true)
	}
}

func (w *Watcher) isTrackedAuthFile(path string) bool {
	normalized := w.normalizeAuthPath(path)
	authRoot := strings.TrimSpace(w.authRootDir())
	w.clientsMutex.RLock()
	defer w.clientsMutex.RUnlock()
	if _, ok := w.lastAuthHashes[normalized]; ok {
		return true
	}
	if _, ok := w.fileAuthsByPath[normalized]; ok {
		return true
	}
	for _, auth := range w.currentAuths {
		if auth == nil {
			continue
		}
		candidate := strings.TrimSpace(auth.FileName)
		if auth.Attributes != nil {
			if value := strings.TrimSpace(auth.Attributes["path"]); value != "" {
				candidate = value
			} else if value := strings.TrimSpace(auth.Attributes["source"]); value != "" {
				candidate = value
			}
		}
		if candidate == "" {
			continue
		}
		if !filepath.IsAbs(candidate) && authRoot != "" {
			candidate = filepath.Join(authRoot, filepath.FromSlash(candidate))
		}
		if w.normalizeAuthPath(candidate) == normalized {
			return true
		}
	}
	return false
}

func (w *Watcher) authFileUnchanged(path string) (bool, error) {
	// Serialize this preflight read with file-store writes so a committed
	// manager generation is marked before the watcher classifies it.
	unlockPath := authfileguard.Lock(path)
	defer unlockPath()
	return w.authFileUnchangedLocked(path)
}

func (w *Watcher) authFileUnchangedLocked(path string) (bool, error) {
	if info, errInfo := os.Lstat(path); errInfo == nil && info.Mode()&os.ModeSymlink != 0 {
		return false, os.ErrInvalid
	}
	data, errRead := readAuthFileUnderRoot(w.authRootDir(), path)
	if errRead != nil {
		return false, errRead
	}
	if len(data) == 0 {
		return false, nil
	}
	sum := sha256.Sum256(data)
	curHash := hex.EncodeToString(sum[:])
	if w.adoptManagerPersistedAuthFile(path, data, curHash) {
		return true, nil
	}

	normalized := w.normalizeAuthPath(path)
	w.clientsMutex.RLock()
	prevHash, ok := w.lastAuthHashes[normalized]
	_, quarantined := w.retiredAuthPaths[normalized]
	_, persistencePending := w.retiredDeletes[normalized]
	deleteHash, tombstoned := w.retiredDeleteHashes[normalized]
	w.clientsMutex.RUnlock()
	if tombstoned && (w.storePersister == nil || (deleteHash != "" && deleteHash == curHash)) {
		return true, nil
	}
	if ok && prevHash == curHash {
		return !quarantined || persistencePending || authfileguard.IsRetired(path), nil
	}
	return false, nil
}

func (w *Watcher) isKnownAuthFile(path string) bool {
	normalized := w.normalizeAuthPath(path)
	w.clientsMutex.RLock()
	defer w.clientsMutex.RUnlock()
	_, ok := w.lastAuthHashes[normalized]
	return ok
}

func (w *Watcher) normalizeAuthPath(path string) string {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return ""
	}
	cleaned := filepath.Clean(trimmed)
	if runtime.GOOS == "windows" {
		cleaned = strings.TrimPrefix(cleaned, `\\?\`)
		cleaned = strings.ToLower(cleaned)
	}
	return cleaned
}

func (w *Watcher) shouldDebounceRemove(normalizedPath string, now time.Time) bool {
	if normalizedPath == "" {
		return false
	}
	w.clientsMutex.Lock()
	if w.lastRemoveTimes == nil {
		w.lastRemoveTimes = make(map[string]time.Time)
	}
	if last, ok := w.lastRemoveTimes[normalizedPath]; ok {
		if now.Sub(last) < authRemoveDebounceWindow {
			w.clientsMutex.Unlock()
			return true
		}
	}
	w.lastRemoveTimes[normalizedPath] = now
	if len(w.lastRemoveTimes) > 128 {
		cutoff := now.Add(-2 * authRemoveDebounceWindow)
		for p, t := range w.lastRemoveTimes {
			if t.Before(cutoff) {
				delete(w.lastRemoveTimes, p)
			}
		}
	}
	w.clientsMutex.Unlock()
	return false
}

func (w *Watcher) clearRemoveDebounce(normalizedPath string) {
	if normalizedPath == "" {
		return
	}
	w.clientsMutex.Lock()
	delete(w.lastRemoveTimes, normalizedPath)
	w.clientsMutex.Unlock()
}
