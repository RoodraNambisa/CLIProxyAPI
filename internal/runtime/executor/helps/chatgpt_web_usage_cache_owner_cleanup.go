package helps

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func ensureChatGPTWebUsageCacheOrphanMarker(path, expectedID string, now time.Time) (time.Time, error) {
	root, directoryInfo, _, _, _, valid, errOpen := openValidatedChatGPTWebUsageCacheRoot(path, expectedID)
	if errOpen != nil || !valid {
		if errOpen != nil {
			return time.Time{}, errOpen
		}
		return time.Time{}, errors.New("usage cache directory changed while marking orphan")
	}
	defer func() { _ = root.Close() }()
	lockFile, errOpen := root.OpenFile(chatGPTWebUsageCacheOwnerLockName, os.O_RDWR, 0)
	if errOpen != nil {
		return time.Time{}, errOpen
	}
	locked, errLock := lockChatGPTWebUsageFile(lockFile, true)
	if errLock != nil {
		_ = lockFile.Close()
		return time.Time{}, errLock
	}
	if !locked {
		_ = lockFile.Close()
		return time.Time{}, errors.New("usage cache directory is active")
	}
	defer func() {
		_ = unlockChatGPTWebUsageFile(lockFile)
		_ = lockFile.Close()
	}()
	if _, _, _, _, valid, errValidate := validateChatGPTWebUsageCacheRoot(root, expectedID); errValidate != nil ||
		!valid || !chatGPTWebUsageCachePathMatches(path, directoryInfo) {
		if errValidate != nil {
			return time.Time{}, errValidate
		}
		return time.Time{}, errors.New("usage cache directory changed while marking orphan")
	}
	file, errCreate := root.OpenFile(
		chatGPTWebUsageCacheOrphanMarkerName,
		os.O_WRONLY|os.O_CREATE|os.O_EXCL,
		0o600,
	)
	if errCreate == nil {
		if errClose := file.Close(); errClose != nil {
			return time.Time{}, errClose
		}
		markerPath := filepath.Join(path, chatGPTWebUsageCacheOrphanMarkerName)
		if errTimes := os.Chtimes(markerPath, now, now); errTimes != nil {
			return time.Time{}, errTimes
		}
	} else if !errors.Is(errCreate, fs.ErrExist) {
		return time.Time{}, errCreate
	}
	info, errInfo := root.Lstat(chatGPTWebUsageCacheOrphanMarkerName)
	if errInfo != nil {
		return time.Time{}, errInfo
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Size() != 0 {
		return time.Time{}, errors.New("usage cache orphan marker is invalid")
	}
	return info.ModTime().UTC(), nil
}

func removeInactiveChatGPTWebUsageCacheDirectory(path, expectedID string) error {
	root, directoryInfo, _, _, _, valid, errOpen := openValidatedChatGPTWebUsageCacheRoot(path, expectedID)
	if errOpen != nil || !valid {
		if errOpen != nil {
			return errOpen
		}
		return errors.New("usage cache directory changed during cleanup")
	}
	lockFile, errOpen := root.OpenFile(chatGPTWebUsageCacheOwnerLockName, os.O_RDWR, 0)
	if errOpen != nil {
		_ = root.Close()
		return errOpen
	}
	locked, errLock := lockChatGPTWebUsageFile(lockFile, true)
	if errLock != nil {
		_ = lockFile.Close()
		_ = root.Close()
		return errLock
	}
	if !locked {
		_ = lockFile.Close()
		_ = root.Close()
		return errors.New("usage cache directory is active")
	}
	releaseLock := func() error {
		errUnlock := unlockChatGPTWebUsageFile(lockFile)
		errClose := lockFile.Close()
		errCloseRoot := root.Close()
		return errors.Join(errUnlock, errClose, errCloseRoot)
	}
	if _, _, _, _, valid, errValidate := validateChatGPTWebUsageCacheRoot(root, expectedID); errValidate != nil ||
		!valid || !chatGPTWebUsageCachePathMatches(path, directoryInfo) {
		errRelease := releaseLock()
		if errValidate != nil {
			return errors.Join(errValidate, errRelease)
		}
		return errors.Join(errors.New("usage cache directory changed during cleanup"), errRelease)
	}
	if errCloseRoot := root.Close(); errCloseRoot != nil {
		return errors.Join(errCloseRoot, unlockChatGPTWebUsageFile(lockFile), lockFile.Close())
	}
	root = nil
	quarantinePath, errQuarantine := quarantineChatGPTWebUsageCacheDirectory(path, directoryInfo, expectedID)
	if errQuarantine != nil {
		return errors.Join(errQuarantine, unlockChatGPTWebUsageFile(lockFile), lockFile.Close())
	}
	errRelease := errors.Join(unlockChatGPTWebUsageFile(lockFile), lockFile.Close())
	errRemove := removeQuarantinedChatGPTWebUsageCacheDirectory(quarantinePath, directoryInfo, expectedID)
	return errors.Join(errRelease, errRemove)
}

func removeInactiveChatGPTWebUsageCleanupDirectory(path, expectedID string) error {
	root, entries, valid, errOpen := openChatGPTWebUsageCleanupRoot(path, nil, expectedID)
	if errOpen != nil {
		return errOpen
	}
	if !valid {
		_ = root.Close()
		return errors.New("usage cache cleanup directory is invalid")
	}
	lockPresent := false
	for _, entry := range entries {
		if entry.Name() == chatGPTWebUsageCacheOwnerLockName {
			lockPresent = true
			break
		}
	}
	var lockFile *os.File
	if lockPresent {
		var errLockFile error
		lockFile, errLockFile = root.OpenFile(chatGPTWebUsageCacheOwnerLockName, os.O_RDWR, 0)
		if errLockFile != nil {
			_ = root.Close()
			return errLockFile
		}
		locked, errLock := lockChatGPTWebUsageFile(lockFile, true)
		if errLock != nil || !locked {
			_ = lockFile.Close()
			_ = root.Close()
			if errLock != nil {
				return errLock
			}
			return errors.New("usage cache cleanup directory is active")
		}
	}
	if lockFile != nil {
		if errUnlock := unlockChatGPTWebUsageFile(lockFile); errUnlock != nil {
			_ = lockFile.Close()
			_ = root.Close()
			return errUnlock
		}
		if errClose := lockFile.Close(); errClose != nil {
			_ = root.Close()
			return errClose
		}
	}
	errRemove := removeChatGPTWebUsageCleanupRoot(root, entries)
	errCloseRoot := root.Close()
	if errRemove != nil {
		return errors.Join(errRemove, errCloseRoot)
	}
	errRemoveDirectory := os.Remove(path)
	return errors.Join(errCloseRoot, errRemoveDirectory)
}

func removeChatGPTWebUsageCacheOwnedDirectory(owned *chatGPTWebUsageCacheOwnedDirectory) error {
	if owned == nil {
		return nil
	}
	var errRootClose, errUnlock, errClose error
	if owned.root != nil {
		errRootClose = owned.root.Close()
		owned.root = nil
	}
	quarantinePath, errQuarantine := quarantineChatGPTWebUsageCacheDirectory(owned.path, owned.info, owned.instanceID)
	if owned.lockFile != nil {
		errUnlock = unlockChatGPTWebUsageFile(owned.lockFile)
		errClose = owned.lockFile.Close()
		owned.lockFile = nil
	}
	if errors.Is(errQuarantine, fs.ErrNotExist) {
		errQuarantine = nil
	}
	if errQuarantine != nil {
		return errors.Join(errQuarantine, errRootClose, errUnlock, errClose)
	}
	errRemove := removeQuarantinedChatGPTWebUsageCacheDirectory(
		quarantinePath,
		owned.info,
		owned.instanceID,
	)
	if errors.Is(errRemove, fs.ErrNotExist) {
		errRemove = nil
	}
	return errors.Join(errRootClose, errUnlock, errClose, errRemove)
}

func quarantineChatGPTWebUsageCacheDirectory(path string, expected fs.FileInfo, instanceID string) (string, error) {
	info, errInfo := os.Lstat(path)
	if errInfo != nil {
		return "", errInfo
	}
	if expected == nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || !os.SameFile(expected, info) {
		return "", errors.New("usage cache directory identity changed during cleanup")
	}
	randomID, errRandomID := newChatGPTWebUsageCacheRandomID()
	if errRandomID != nil {
		return "", errRandomID
	}
	quarantinePath := filepath.Join(
		filepath.Dir(path),
		chatGPTWebUsageCacheCleanupPrefix+instanceID+"-"+randomID,
	)
	if errRename := os.Rename(path, quarantinePath); errRename != nil {
		return "", errRename
	}
	movedInfo, errMovedInfo := os.Lstat(quarantinePath)
	if errMovedInfo == nil && movedInfo.IsDir() && movedInfo.Mode()&os.ModeSymlink == 0 && os.SameFile(expected, movedInfo) {
		root, errRoot := os.OpenRoot(quarantinePath)
		if errRoot == nil {
			errMarker := root.WriteFile(
				chatGPTWebUsageCacheCleanupMarkerName,
				[]byte(instanceID),
				0o600,
			)
			errCloseRoot := root.Close()
			if errMarker == nil && errCloseRoot == nil {
				return quarantinePath, nil
			}
			_ = os.Remove(filepath.Join(quarantinePath, chatGPTWebUsageCacheCleanupMarkerName))
			errRestore := os.Rename(quarantinePath, path)
			return "", errors.Join(errMarker, errCloseRoot, errRestore)
		}
		errRestore := os.Rename(quarantinePath, path)
		return "", errors.Join(errRoot, errRestore)
	}
	errRestore := os.Rename(quarantinePath, path)
	if errMovedInfo != nil {
		return "", errors.Join(errMovedInfo, errRestore)
	}
	return "", errors.Join(errors.New("usage cache directory identity changed during quarantine"), errRestore)
}

func removeQuarantinedChatGPTWebUsageCacheDirectory(path string, expected fs.FileInfo, instanceID string) error {
	root, entries, valid, errOpen := openChatGPTWebUsageCleanupRoot(path, expected, instanceID)
	if errOpen != nil {
		return errOpen
	}
	if !valid {
		_ = root.Close()
		return errors.New("usage cache quarantine contents changed during cleanup")
	}
	errRemove := removeChatGPTWebUsageCleanupRoot(root, entries)
	errCloseRoot := root.Close()
	if errRemove != nil {
		return errors.Join(errRemove, errCloseRoot)
	}
	errRemoveDirectory := os.Remove(path)
	return errors.Join(errCloseRoot, errRemoveDirectory)
}

func openChatGPTWebUsageCleanupRoot(
	path string,
	expected fs.FileInfo,
	instanceID string,
) (*os.Root, []fs.DirEntry, bool, error) {
	root, errRoot := os.OpenRoot(path)
	if errRoot != nil {
		return nil, nil, false, errRoot
	}
	info, errInfo := root.Lstat(".")
	if errInfo != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 ||
		(expected != nil && !os.SameFile(expected, info)) {
		_ = root.Close()
		if errInfo != nil {
			return nil, nil, false, errInfo
		}
		return nil, nil, false, errors.New("usage cache cleanup directory identity changed")
	}
	entries, errRead := fs.ReadDir(root.FS(), ".")
	if errRead != nil {
		_ = root.Close()
		return nil, nil, false, errRead
	}
	if len(entries) == 0 {
		return root, entries, true, nil
	}
	cleanupMarkerPresent := false
	manifestPresent := false
	for _, entry := range entries {
		entryInfo, errEntry := root.Lstat(entry.Name())
		if errEntry != nil || entryInfo.Mode()&os.ModeSymlink != 0 || !entryInfo.Mode().IsRegular() {
			_ = root.Close()
			return nil, nil, false, errEntry
		}
		switch entry.Name() {
		case chatGPTWebUsageCacheOwnerLockName,
			chatGPTWebUsageCacheOrphanMarkerName:
		case chatGPTWebUsageCacheOwnerManifestName:
			manifestPresent = true
		case chatGPTWebUsageCacheCleanupMarkerName:
			cleanupMarkerPresent = true
		default:
			if !chatGPTWebUsageCacheFilePattern.MatchString(entry.Name()) {
				_ = root.Close()
				return nil, nil, false, nil
			}
		}
	}
	if !cleanupMarkerPresent && !manifestPresent {
		_ = root.Close()
		return nil, nil, false, nil
	}
	markerValid := false
	if cleanupMarkerPresent {
		marker, errMarker := root.ReadFile(chatGPTWebUsageCacheCleanupMarkerName)
		if errMarker == nil && strings.TrimSpace(string(marker)) == instanceID {
			markerValid = true
		}
	}
	if manifestPresent {
		data, errReadManifest := root.ReadFile(chatGPTWebUsageCacheOwnerManifestName)
		if errReadManifest != nil || len(data) > 4096 {
			_ = root.Close()
			if errReadManifest != nil {
				return nil, nil, false, errReadManifest
			}
			return nil, nil, false, errors.New("usage cache owner manifest is too large")
		}
		var manifest chatGPTWebUsageCacheOwnerManifest
		if errDecode := json.Unmarshal(data, &manifest); errDecode != nil ||
			manifest.Version != chatGPTWebUsageCacheOwnerVersion ||
			manifest.InstanceID != instanceID {
			_ = root.Close()
			if errDecode != nil {
				return nil, nil, false, errDecode
			}
			return nil, nil, false, nil
		}
	}
	if !manifestPresent && !markerValid {
		_ = root.Close()
		return nil, nil, false, nil
	}
	return root, entries, true, nil
}

func removeChatGPTWebUsageCleanupRoot(root *os.Root, entries []fs.DirEntry) error {
	if root == nil {
		return errors.New("usage cache cleanup root is unavailable")
	}
	removeByName := func(name string) error {
		for _, entry := range entries {
			if entry.Name() == name {
				return root.Remove(name)
			}
		}
		return nil
	}
	for _, entry := range entries {
		if !chatGPTWebUsageCacheFilePattern.MatchString(entry.Name()) {
			continue
		}
		if errRemove := root.Remove(entry.Name()); errRemove != nil {
			return errRemove
		}
	}
	for _, name := range []string{
		chatGPTWebUsageCacheOrphanMarkerName,
		chatGPTWebUsageCacheOwnerManifestName,
		chatGPTWebUsageCacheOwnerLockName,
		chatGPTWebUsageCacheCleanupMarkerName,
	} {
		if errRemove := removeByName(name); errRemove != nil {
			return errRemove
		}
	}
	return nil
}

func countChatGPTWebUsageFiles(entries []fs.DirEntry) (int, int64) {
	files := 0
	var bytes int64
	for _, entry := range entries {
		if !chatGPTWebUsageCacheFilePattern.MatchString(entry.Name()) {
			continue
		}
		info, errInfo := entry.Info()
		if errInfo != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		files++
		bytes += info.Size()
	}
	return files, bytes
}

func newChatGPTWebUsageCacheRandomID() (string, error) {
	var randomID [16]byte
	if _, errRandom := rand.Read(randomID[:]); errRandom != nil {
		return "", errRandom
	}
	return hex.EncodeToString(randomID[:]), nil
}

func countLegacyChatGPTWebUsageCacheFiles(path string) (int, int64) {
	entries, errRead := os.ReadDir(path)
	if errRead != nil {
		return 0, 0
	}
	files := 0
	var bytes int64
	for _, entry := range entries {
		if !chatGPTWebUsageCacheFilePattern.MatchString(entry.Name()) {
			continue
		}
		info, errInfo := entry.Info()
		if errInfo != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		files++
		bytes += info.Size()
	}
	return files, bytes
}

func countRetainedChatGPTWebUsageCacheFiles(path string) (int, int64) {
	info, errInfo := os.Lstat(path)
	if errInfo != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return 0, 0
	}
	entries, errRead := os.ReadDir(path)
	if errRead != nil {
		return 0, 0
	}
	files := 0
	var bytes int64
	for _, entry := range entries {
		info, errInfo := entry.Info()
		if errInfo != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if entry.Name() == chatGPTWebUsageCacheOwnerLockName ||
			entry.Name() == chatGPTWebUsageCacheOwnerManifestName {
			continue
		}
		files++
		bytes += info.Size()
	}
	return files, bytes
}

func (cache *ChatGPTWebUsageCache) applyUsageCacheCleanupResult(base string, result chatGPTWebUsageCacheCleanupResult) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.inventoryByBase == nil {
		cache.inventoryByBase = make(map[string]chatGPTWebUsageCacheCleanupResult)
	}
	base = filepath.Clean(base)
	cache.inventoryByBase[base] = result
	cache.retainedOrphanBytes[base] = result.orphanBytes
	cache.stats.CleanupCount += result.cleanupCount
	cache.stats.CleanupErrors += result.cleanupErrors
	cache.recomputeUsageCacheInventoryStatsLocked()
	if !result.cleanedAt.IsZero() {
		cleanedAt := result.cleanedAt
		cache.stats.LastCleanupAt = &cleanedAt
	}
}

func (cache *ChatGPTWebUsageCache) recomputeUsageCacheInventoryStatsLocked() {
	cache.stats.OrphanDirectoryCount = 0
	cache.stats.OrphanFileCount = 0
	cache.stats.OrphanBytes = 0
	cache.stats.LegacyDirectoryCount = 0
	cache.stats.LegacyFileCount = 0
	cache.stats.LegacyBytes = 0
	for _, inventory := range cache.inventoryByBase {
		cache.stats.OrphanDirectoryCount += inventory.orphanDirectories
		cache.stats.OrphanFileCount += inventory.orphanFiles
		cache.stats.OrphanBytes += inventory.orphanBytes
		cache.stats.LegacyDirectoryCount += inventory.legacyDirectories
		cache.stats.LegacyFileCount += inventory.legacyFiles
		cache.stats.LegacyBytes += inventory.legacyBytes
	}
	cache.stats.RetainedOrphanBytes = 0
	for _, bytes := range cache.retainedOrphanBytes {
		cache.stats.RetainedOrphanBytes += bytes
	}
}

func (cache *ChatGPTWebUsageCache) recordUsageCacheCleanupError() {
	cache.mu.Lock()
	cache.stats.CleanupErrors++
	cache.mu.Unlock()
}
