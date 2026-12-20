// clients.go implements watcher client lifecycle logic and persistence helpers.
// It reloads clients, handles incremental auth file changes, and persists updates when supported.
package watcher

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/watcher/synthesizer"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

var errSymlinkAuthFile = errors.New("symlink auth file")

type authFileVersion struct {
	hash string
	info fs.FileInfo
}

func readAuthFileUnderRoot(authDir, path string) ([]byte, error) {
	data, _, err := readAuthFileVersionUnderRoot(authDir, path)
	return data, err
}

func readAuthFileVersionUnderRoot(authDir, path string) ([]byte, authFileVersion, error) {
	authDir = strings.TrimSpace(authDir)
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, authFileVersion{}, os.ErrInvalid
	}
	if authDir == "" {
		authDir = filepath.Dir(path)
	}
	authDir, errAbs := filepath.Abs(authDir)
	if errAbs != nil {
		return nil, authFileVersion{}, errAbs
	}
	lexicalAuthDir := filepath.Clean(authDir)
	authDir = lexicalAuthDir
	if resolved, errEval := filepath.EvalSymlinks(authDir); errEval == nil {
		authDir = filepath.Clean(resolved)
	} else if !os.IsNotExist(errEval) {
		return nil, authFileVersion{}, errEval
	}
	path, errAbs = filepath.Abs(path)
	if errAbs != nil {
		return nil, authFileVersion{}, errAbs
	}
	path = filepath.Clean(path)
	relativePath, errRel := filepath.Rel(lexicalAuthDir, path)
	if errRel != nil || relativePath == ".." || strings.HasPrefix(relativePath, ".."+string(filepath.Separator)) {
		relativePath, errRel = filepath.Rel(authDir, path)
	}
	if errRel != nil || relativePath == ".." || strings.HasPrefix(relativePath, ".."+string(filepath.Separator)) {
		return nil, authFileVersion{}, os.ErrPermission
	}
	root, errOpen := os.OpenRoot(authDir)
	if errOpen != nil {
		return nil, authFileVersion{}, errOpen
	}
	defer func() { _ = root.Close() }()
	return readAuthFileVersionAtRoot(root, relativePath)
}

func readAuthFileVersionAtRoot(root *os.Root, relativePath string) ([]byte, authFileVersion, error) {
	if root == nil || strings.TrimSpace(relativePath) == "" {
		return nil, authFileVersion{}, os.ErrInvalid
	}
	before, errBefore := root.Lstat(relativePath)
	if errBefore != nil {
		return nil, authFileVersion{}, errBefore
	}
	if before.Mode()&os.ModeSymlink != 0 {
		return nil, authFileVersion{}, errSymlinkAuthFile
	}
	if !before.Mode().IsRegular() {
		return nil, authFileVersion{}, fmt.Errorf("auth file is not regular")
	}
	file, errFile := root.Open(relativePath)
	if errFile != nil {
		return nil, authFileVersion{}, errFile
	}
	defer func() { _ = file.Close() }()
	opened, errOpened := file.Stat()
	if errOpened != nil {
		return nil, authFileVersion{}, errOpened
	}
	after, errAfter := root.Lstat(relativePath)
	if errAfter != nil {
		return nil, authFileVersion{}, errAfter
	}
	if after.Mode()&os.ModeSymlink != 0 || !after.Mode().IsRegular() || !os.SameFile(before, opened) || !os.SameFile(after, opened) {
		return nil, authFileVersion{}, fmt.Errorf("auth file changed while opening")
	}
	data, errRead := io.ReadAll(file)
	if errRead != nil {
		return nil, authFileVersion{}, errRead
	}
	opened, errOpened = authfileguard.HardenChatGPTWebCredentialFile(file, opened, data)
	if errOpened != nil {
		return nil, authFileVersion{}, errOpened
	}
	sum := sha256.Sum256(data)
	return data, authFileVersion{hash: hex.EncodeToString(sum[:]), info: opened}, nil
}

type authFileScanStats struct {
	scanned   int
	readable  int
	projected int
	skipped   int
}

type authUpdateStats struct {
	unchanged int
	added     int
	modified  int
	deleted   int
}

type authReloadStats struct {
	scan              authFileScanStats
	updates           authUpdateStats
	scanDuration      time.Duration
	reconcileDuration time.Duration
}

type authFileScanJob struct {
	relativePath string
	fullPath     string
}

func sameAuthFileVersion(expected, current authFileVersion) bool {
	if expected.hash == "" || expected.hash != current.hash {
		return false
	}
	if expected.info == nil {
		return true
	}
	return current.info != nil &&
		os.SameFile(expected.info, current.info) &&
		expected.info.Size() == current.info.Size() &&
		expected.info.ModTime().Equal(current.info.ModTime())
}

func (w *Watcher) authRootDir() string {
	if w == nil {
		return ""
	}
	if authDir := strings.TrimSpace(w.authDir); authDir != "" {
		return authDir
	}
	w.clientsMutex.RLock()
	defer w.clientsMutex.RUnlock()
	if w.config == nil {
		return ""
	}
	return strings.TrimSpace(w.config.AuthDir)
}

func (w *Watcher) reloadClients(rescanAuth bool, affectedOAuthProviders []string, forceAuthRefresh bool) {
	_ = w.reloadClientsWithOptions(rescanAuth, affectedOAuthProviders, forceAuthRefresh, false, true)
}

func (w *Watcher) reloadClientsWithOptions(rescanAuth bool, affectedOAuthProviders []string, forceAuthRefresh, resolveTombstoneReplacements, notifyRuntime bool) authReloadStats {
	var reloadStats authReloadStats
	log.Debugf("starting full client load process")

	w.clientsMutex.RLock()
	cfg := w.config
	w.clientsMutex.RUnlock()

	if cfg == nil {
		log.Error("config is nil, cannot reload clients")
		return reloadStats
	}

	// Let the service apply or reject the candidate before rebuilding clients.
	// The callback may replace the watcher snapshot with the last valid runtime
	// configuration when application fails, or with a startup-safe snapshot when
	// the file contains settings that require a restart.
	if notifyRuntime && w.reloadCallback != nil {
		log.Debugf("triggering server update callback before client reload")
		w.reloadCallback(cfg)
		w.clientsMutex.RLock()
		cfg = w.config
		w.clientsMutex.RUnlock()
		if cfg == nil {
			log.Error("runtime config is nil after reload callback")
			return reloadStats
		}
	}

	if len(affectedOAuthProviders) > 0 {
		w.clientsMutex.Lock()
		if w.currentAuths != nil {
			filtered := make(map[string]*coreauth.Auth, len(w.currentAuths))
			for id, auth := range w.currentAuths {
				if auth == nil {
					continue
				}
				provider := strings.ToLower(strings.TrimSpace(auth.Provider))
				if _, match := matchProvider(provider, affectedOAuthProviders); match {
					continue
				}
				filtered[id] = auth
			}
			w.currentAuths = filtered
			log.Debugf("applying oauth-excluded-models to providers %v", affectedOAuthProviders)
		} else {
			w.currentAuths = nil
		}
		w.clientsMutex.Unlock()
	}

	geminiAPIKeyCount, vertexCompatAPIKeyCount, claudeAPIKeyCount, codexAPIKeyCount, openAICompatCount := BuildAPIKeyClients(cfg)
	totalAPIKeyClients := geminiAPIKeyCount + vertexCompatAPIKeyCount + claudeAPIKeyCount + codexAPIKeyCount + openAICompatCount
	log.Debugf("loaded %d API key clients", totalAPIKeyClients)

	var authFileCount int
	if rescanAuth {
		scanStarted := time.Now()
		reloadStats.scan = w.scanAuthFilesForReload(cfg, resolveTombstoneReplacements)
		reloadStats.scanDuration = time.Since(scanStarted)
		authFileCount = reloadStats.scan.scanned
		log.Debugf("auth directory scan complete - found %d .json files, %d readable, %d projected, %d skipped", reloadStats.scan.scanned, reloadStats.scan.readable, reloadStats.scan.projected, reloadStats.scan.skipped)
	} else {
		w.reprojectCachedFileAuths(cfg)
		w.clientsMutex.RLock()
		authFileCount = len(w.lastAuthHashes)
		w.clientsMutex.RUnlock()
		log.Debugf("skipping auth directory rescan; retaining %d existing auth files", authFileCount)
	}

	totalNewClients := authFileCount + geminiAPIKeyCount + vertexCompatAPIKeyCount + claudeAPIKeyCount + codexAPIKeyCount + openAICompatCount

	reconcileStarted := time.Now()
	reloadStats.updates = w.refreshAuthState(forceAuthRefresh)
	reloadStats.reconcileDuration = time.Since(reconcileStarted)

	log.Infof("full client load complete - %d clients (%d auth files + %d Gemini API keys + %d Vertex API keys + %d Claude API keys + %d Codex keys + %d OpenAI-compat)",
		totalNewClients,
		authFileCount,
		geminiAPIKeyCount,
		vertexCompatAPIKeyCount,
		claudeAPIKeyCount,
		codexAPIKeyCount,
		openAICompatCount,
	)
	return reloadStats
}

func (w *Watcher) scanAuthFilesForReload(cfg *config.Config, resolveTombstoneReplacements bool) authFileScanStats {
	stats := authFileScanStats{}
	cacheAuthContents := log.IsLevelEnabled(log.DebugLevel)
	w.resetAuthFileCaches(cacheAuthContents)
	if cfg == nil {
		return stats
	}
	authDir, errResolveAuthDir := util.ResolveAuthDir(cfg.AuthDir)
	if errResolveAuthDir != nil {
		log.Errorf("failed to resolve auth directory: %v", errResolveAuthDir)
		return stats
	}
	if authDir == "" {
		return stats
	}
	absAuthDir, errAbs := filepath.Abs(authDir)
	if errAbs != nil {
		log.Errorf("failed to resolve absolute auth directory: %v", errAbs)
		return stats
	}
	rootPath := filepath.Clean(absAuthDir)
	if resolved, errEval := filepath.EvalSymlinks(rootPath); errEval == nil {
		rootPath = filepath.Clean(resolved)
	} else if !os.IsNotExist(errEval) {
		log.Errorf("failed to resolve auth directory symlinks: %v", errEval)
		return stats
	}
	root, errRoot := os.OpenRoot(rootPath)
	if errRoot != nil {
		log.Errorf("failed to open auth directory: %v", errRoot)
		return stats
	}
	defer func() {
		if errClose := root.Close(); errClose != nil {
			log.WithError(errClose).Warn("failed to close auth directory root")
		}
	}()
	directory, errOpenDir := root.Open(".")
	if errOpenDir != nil {
		log.Errorf("failed to open auth directory for enumeration: %v", errOpenDir)
		return stats
	}
	defer func() {
		if errClose := directory.Close(); errClose != nil {
			log.WithError(errClose).Warn("failed to close auth directory enumeration handle")
		}
	}()
	entries, errReadDir := directory.ReadDir(-1)
	if errReadDir != nil {
		log.Errorf("failed to read auth directory: %v", errReadDir)
		return stats
	}
	jobs := make([]authFileScanJob, 0, len(entries))
	for _, entry := range entries {
		if entry == nil || entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(strings.ToLower(name), ".json") {
			continue
		}
		jobs = append(jobs, authFileScanJob{
			relativePath: name,
			fullPath:     filepath.Join(absAuthDir, name),
		})
	}
	stats.scanned = len(jobs)
	if len(jobs) == 0 {
		return stats
	}
	workerCount := runtime.GOMAXPROCS(0)
	if workerCount > 8 {
		workerCount = 8
	}
	if workerCount < 1 {
		workerCount = 1
	}
	jobQueue := make(chan authFileScanJob)
	results := make(chan bool, len(jobs))
	var workers sync.WaitGroup
	workers.Add(workerCount)
	for index := 0; index < workerCount; index++ {
		go func() {
			defer workers.Done()
			for job := range jobQueue {
				results <- w.cacheAuthFileForReloadAtRoot(cfg, absAuthDir, root, job, cacheAuthContents, resolveTombstoneReplacements)
			}
		}()
	}
	go func() {
		for _, job := range jobs {
			jobQueue <- job
		}
		close(jobQueue)
		workers.Wait()
		close(results)
	}()
	for readable := range results {
		if readable {
			stats.readable++
		}
	}
	w.clientsMutex.RLock()
	stats.projected = len(w.fileAuthsByPath)
	w.clientsMutex.RUnlock()
	stats.skipped = stats.scanned - stats.projected
	if stats.skipped < 0 {
		stats.skipped = 0
	}
	return stats
}

func (w *Watcher) resetAuthFileCaches(cacheAuthContents bool) {
	w.clientsMutex.Lock()
	defer w.clientsMutex.Unlock()
	w.lastAuthHashes = make(map[string]string)
	if cacheAuthContents {
		w.lastAuthContents = make(map[string]*coreauth.Auth)
	} else {
		w.lastAuthContents = nil
	}
	w.fileAuthsByPath = make(map[string]map[string]*coreauth.Auth)
	if w.retiredAuthPaths == nil {
		w.retiredAuthPaths = make(map[string]struct{})
	}
}

func (w *Watcher) reprojectCachedFileAuths(cfg *config.Config) {
	if cfg == nil {
		return
	}
	w.clientsMutex.Lock()
	defer w.clientsMutex.Unlock()
	for normalizedPath, auths := range w.fileAuthsByPath {
		next := make(map[string]*coreauth.Auth, len(auths))
		for id, auth := range auths {
			if auth == nil {
				continue
			}
			projected := auth.Clone()
			path := normalizedPath
			if projected.Attributes != nil {
				if value := strings.TrimSpace(projected.Attributes["path"]); value != "" {
					path = value
				}
			}
			if errProjection := coreauth.ApplyFileAuthProjection(projected, coreauth.FileAuthProjectionOptions{
				Config:  cfg,
				AuthDir: cfg.AuthDir,
				Path:    path,
				Now:     projected.UpdatedAt,
			}); errProjection != nil {
				log.WithError(errProjection).Warnf("failed to reproject cached auth %s", id)
				next[id] = auth.Clone()
				continue
			}
			next[id] = projected
		}
		if len(next) == 0 {
			delete(w.fileAuthsByPath, normalizedPath)
			continue
		}
		w.fileAuthsByPath[normalizedPath] = next
	}
}

func (w *Watcher) cacheAuthFileForReload(cfg *config.Config, authDir, path string, cacheAuthContents, resolveTombstoneReplacement bool) {
	unlockPath := authfileguard.Lock(path)
	defer unlockPath()
	data, version, errReadFile := readAuthFileVersionUnderRoot(authDir, path)
	if errReadFile != nil || len(data) == 0 {
		return
	}
	w.cacheAuthFileDataForReload(cfg, authDir, path, data, version.hash, cacheAuthContents, resolveTombstoneReplacement)
}

func (w *Watcher) cacheAuthFileForReloadAtRoot(cfg *config.Config, authDir string, root *os.Root, job authFileScanJob, cacheAuthContents, resolveTombstoneReplacement bool) bool {
	// Keep the path lock until the snapshot reaches the cache. Incremental file
	// events use the same order, so a newer file generation cannot be overwritten.
	unlockPath := authfileguard.Lock(job.fullPath)
	defer unlockPath()
	reader := readAuthFileVersionAtRoot
	if w.readAuthFileAtRoot != nil {
		reader = w.readAuthFileAtRoot
	}
	data, version, errReadFile := reader(root, job.relativePath)
	if errReadFile != nil || len(data) == 0 {
		return false
	}
	w.cacheAuthFileDataForReload(cfg, authDir, job.fullPath, data, version.hash, cacheAuthContents, resolveTombstoneReplacement)
	return true
}

func (w *Watcher) cacheAuthFileDataForReload(cfg *config.Config, authDir, path string, data []byte, currentHash string, cacheAuthContents, resolveTombstoneReplacement bool) {
	var metadata map[string]any
	metadataValid := json.Unmarshal(data, &metadata) == nil

	var pathAuths map[string]*coreauth.Auth
	retiredFile := false
	if metadataValid {
		ctx := &synthesizer.SynthesisContext{
			Config:      cfg,
			AuthDir:     authDir,
			Now:         time.Now(),
			IDGenerator: synthesizer.NewStableIDGenerator(),
		}
		var projected []*coreauth.Auth
		projected, retiredFile = synthesizer.SynthesizeParsedAuthFile(ctx, path, metadata)
		pathAuths = authSliceToMap(projected)
	}
	if retiredFile {
		authfileguard.MarkRetired(path)
	}
	normalizedPath := w.normalizeAuthPath(path)
	confirmReplacement := resolveTombstoneReplacement && w.shouldConfirmAuthDeleteTombstoneReplacement(normalizedPath, data)

	var cachedAuth *coreauth.Auth
	if cacheAuthContents && metadataValid {
		cachedAuth = &coreauth.Auth{}
		cachedAuth.Prefix, _ = metadata["prefix"].(string)
		cachedAuth.ProxyURL, _ = metadata["proxy_url"].(string)
		cachedAuth.Disabled, _ = metadata["disabled"].(bool)
	}

	w.clientsMutex.Lock()
	if w.lastAuthHashes == nil {
		w.lastAuthHashes = make(map[string]string)
	}
	if w.fileAuthsByPath == nil {
		w.fileAuthsByPath = make(map[string]map[string]*coreauth.Auth)
	}
	if w.retiredAuthPaths == nil {
		w.retiredAuthPaths = make(map[string]struct{})
	}
	w.lastAuthHashes[normalizedPath] = currentHash
	if retiredFile {
		w.retiredAuthPaths[normalizedPath] = struct{}{}
	}
	if cachedAuth != nil {
		if w.lastAuthContents == nil {
			w.lastAuthContents = make(map[string]*coreauth.Auth)
		}
		w.lastAuthContents[normalizedPath] = cachedAuth
	}
	if _, retiredPath := w.retiredAuthPaths[normalizedPath]; retiredPath {
		delete(w.fileAuthsByPath, normalizedPath)
		w.clientsMutex.Unlock()
		if confirmReplacement {
			w.addOrUpdateClientLocked(path)
		}
		return
	}
	if len(pathAuths) > 0 {
		w.fileAuthsByPath[normalizedPath] = cloneAuthMap(pathAuths)
	} else {
		delete(w.fileAuthsByPath, normalizedPath)
	}
	w.clientsMutex.Unlock()
}

func (w *Watcher) adoptManagerPersistedAuthFile(path string, data []byte, hash string) bool {
	if w == nil || path == "" || len(data) == 0 || hash == "" || authfileguard.IsRetired(path) {
		return false
	}
	normalized := w.normalizeAuthPath(path)
	w.clientsMutex.Lock()
	defer w.clientsMutex.Unlock()
	if _, retired := w.retiredAuthPaths[normalized]; retired {
		return false
	}
	if _, pending := w.retiredDeletes[normalized]; pending {
		return false
	}
	if _, tombstoned := w.retiredDeleteHashes[normalized]; tombstoned {
		return false
	}
	if w.config == nil {
		return false
	}
	if !authfileguard.ConsumeManagerPersistedGeneration(path, hash) {
		return false
	}
	if w.lastAuthHashes == nil {
		w.lastAuthHashes = make(map[string]string)
	}
	w.lastAuthHashes[normalized] = hash
	sctx := &synthesizer.SynthesisContext{
		Config:      w.config,
		AuthDir:     w.authDir,
		Now:         time.Now(),
		IDGenerator: synthesizer.NewStableIDGenerator(),
	}
	newByID := authSliceToMap(synthesizer.SynthesizeAuthFile(sctx, path, data))
	if w.fileAuthsByPath == nil {
		w.fileAuthsByPath = make(map[string]map[string]*coreauth.Auth)
	}
	oldByID := cloneAuthMap(w.fileAuthsByPath[normalized])
	if len(newByID) > 0 {
		w.fileAuthsByPath[normalized] = cloneAuthMap(newByID)
	} else {
		delete(w.fileAuthsByPath, normalized)
	}
	if log.IsLevelEnabled(log.DebugLevel) {
		var cached coreauth.Auth
		if json.Unmarshal(data, &cached) == nil {
			if w.lastAuthContents == nil {
				w.lastAuthContents = make(map[string]*coreauth.Auth)
			}
			w.lastAuthContents[normalized] = &cached
		}
	}
	_ = w.computePerPathUpdatesLocked(oldByID, newByID)
	return true
}

func (w *Watcher) shouldConfirmAuthDeleteTombstoneReplacement(normalized string, data []byte) bool {
	w.clientsMutex.RLock()
	defer w.clientsMutex.RUnlock()
	expectedHash, tombstoned := w.retiredDeleteHashes[normalized]
	_, pending := w.retiredDeletes[normalized]
	return tombstoned && !pending && w.storePersister != nil && (expectedHash == "" || !coreauth.SourceHashMatchesBytes(expectedHash, data))
}

func (w *Watcher) addOrUpdateClient(path string) {
	unlockPath := authfileguard.Lock(path)
	defer unlockPath()
	w.addOrUpdateClientLocked(path)
}
