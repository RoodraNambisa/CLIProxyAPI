package helps

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

func cleanupChatGPTWebUsageCacheBase(
	base string,
	retention time.Duration,
	now time.Time,
) (chatGPTWebUsageCacheCleanupResult, error) {
	return cleanupChatGPTWebUsageCacheBaseWithFileLock(
		base,
		retention,
		now,
		chatGPTWebUsageFileLockSupported(),
	)
}

func cleanupChatGPTWebUsageCacheBaseWithFileLock(
	base string,
	retention time.Duration,
	now time.Time,
	fileLockSupported bool,
) (chatGPTWebUsageCacheCleanupResult, error) {
	result := chatGPTWebUsageCacheCleanupResult{cleanedAt: now.UTC()}
	entries, errRead := os.ReadDir(base)
	if errRead != nil {
		result.cleanupErrors++
		return result, errRead
	}
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(base, name)
		if match := chatGPTWebUsageCacheCleanupPattern.FindStringSubmatch(name); len(match) == 3 {
			if !fileLockSupported {
				files, bytes := countRetainedChatGPTWebUsageCacheFiles(path)
				result.orphanDirectories++
				result.orphanFiles += files
				result.orphanBytes += bytes
				continue
			}
			files, bytes, active, valid, errInspect := inspectChatGPTWebUsageCleanupDirectory(path, match[1])
			if errInspect != nil || !valid {
				result.cleanupErrors++
				files, bytes = countRetainedChatGPTWebUsageCacheFiles(path)
				result.orphanDirectories++
				result.orphanFiles += files
				result.orphanBytes += bytes
				continue
			}
			if active {
				continue
			}
			if errRemove := removeInactiveChatGPTWebUsageCleanupDirectory(path, match[1]); errRemove != nil {
				result.cleanupErrors++
				result.orphanDirectories++
				result.orphanFiles += files
				result.orphanBytes += bytes
				continue
			}
			result.cleanupCount++
			continue
		}
		if match := chatGPTWebUsageCacheDirectoryPattern.FindStringSubmatch(name); len(match) == 2 {
			if !fileLockSupported {
				files, bytes := countRetainedChatGPTWebUsageCacheFiles(path)
				result.orphanDirectories++
				result.orphanFiles += files
				result.orphanBytes += bytes
				continue
			}
			files, bytes, _, active, valid, errInspect := inspectChatGPTWebUsageCacheDirectory(path, match[1])
			if errInspect != nil {
				result.cleanupErrors++
				files, bytes = countRetainedChatGPTWebUsageCacheFiles(path)
				result.orphanDirectories++
				result.orphanFiles += files
				result.orphanBytes += bytes
				continue
			}
			if !valid {
				result.cleanupErrors++
				files, bytes = countRetainedChatGPTWebUsageCacheFiles(path)
				result.orphanDirectories++
				result.orphanFiles += files
				result.orphanBytes += bytes
				continue
			}
			if active {
				continue
			}
			if retention > 0 {
				orphanedAt, errOrphanedAt := ensureChatGPTWebUsageCacheOrphanMarker(path, match[1], now)
				if errOrphanedAt != nil {
					result.cleanupErrors++
					result.orphanDirectories++
					result.orphanFiles += files
					result.orphanBytes += bytes
					continue
				}
				if now.Sub(orphanedAt) < retention {
					result.orphanDirectories++
					result.orphanFiles += files
					result.orphanBytes += bytes
					continue
				}
			}
			if errRemove := removeInactiveChatGPTWebUsageCacheDirectory(path, match[1]); errRemove != nil {
				result.cleanupErrors++
				result.orphanDirectories++
				result.orphanFiles += files
				result.orphanBytes += bytes
				continue
			}
			result.cleanupCount++
			continue
		}
		if chatGPTWebUsageCacheLegacyPattern.MatchString(name) && entry.IsDir() {
			files, bytes := countLegacyChatGPTWebUsageCacheFiles(path)
			result.legacyDirectories++
			result.legacyFiles += files
			result.legacyBytes += bytes
		}
	}
	legacyFiles, legacyBytes := countLegacyChatGPTWebUsageCacheFiles(base)
	result.legacyFiles += legacyFiles
	result.legacyBytes += legacyBytes
	return result, nil
}

func inventoryChatGPTWebUsageCacheBase(base string) (chatGPTWebUsageCacheCleanupResult, error) {
	return inventoryChatGPTWebUsageCacheBaseWithFileLock(base, chatGPTWebUsageFileLockSupported())
}

func inventoryChatGPTWebUsageCacheBaseWithFileLock(
	base string,
	fileLockSupported bool,
) (chatGPTWebUsageCacheCleanupResult, error) {
	var result chatGPTWebUsageCacheCleanupResult
	entries, errRead := os.ReadDir(base)
	if errRead != nil {
		result.cleanupErrors++
		return result, errRead
	}
	recordOrphan := func(files int, bytes int64) {
		result.orphanDirectories++
		result.orphanFiles += files
		result.orphanBytes += bytes
	}
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(base, name)
		if match := chatGPTWebUsageCacheCleanupPattern.FindStringSubmatch(name); len(match) == 3 {
			files, bytes, active, valid, errInspect := inventoryChatGPTWebUsageCleanupDirectory(
				path,
				match[1],
				fileLockSupported,
			)
			if errInspect != nil || !valid {
				result.cleanupErrors++
				files, bytes = countRetainedChatGPTWebUsageCacheFiles(path)
				recordOrphan(files, bytes)
				continue
			}
			if active {
				continue
			}
			recordOrphan(files, bytes)
			continue
		}
		if match := chatGPTWebUsageCacheDirectoryPattern.FindStringSubmatch(name); len(match) == 2 {
			files, bytes, active, valid, errInspect := inventoryChatGPTWebUsageCacheDirectory(
				path,
				match[1],
				fileLockSupported,
			)
			if errInspect != nil || !valid {
				result.cleanupErrors++
				files, bytes = countRetainedChatGPTWebUsageCacheFiles(path)
				recordOrphan(files, bytes)
				continue
			}
			if active {
				continue
			}
			recordOrphan(files, bytes)
			continue
		}
		if chatGPTWebUsageCacheLegacyPattern.MatchString(name) && entry.IsDir() {
			files, bytes := countLegacyChatGPTWebUsageCacheFiles(path)
			result.legacyDirectories++
			result.legacyFiles += files
			result.legacyBytes += bytes
		}
	}
	legacyFiles, legacyBytes := countLegacyChatGPTWebUsageCacheFiles(base)
	result.legacyFiles += legacyFiles
	result.legacyBytes += legacyBytes
	return result, nil
}

func inventoryChatGPTWebUsageCacheDirectory(
	path string,
	expectedID string,
	fileLockSupported bool,
) (int, int64, bool, bool, error) {
	if fileLockSupported {
		files, bytes, _, active, valid, errInspect := inspectChatGPTWebUsageCacheDirectory(path, expectedID)
		return files, bytes, active, valid, errInspect
	}
	files, bytes, _, valid, errValidate := validateChatGPTWebUsageCacheDirectory(path, expectedID)
	return files, bytes, false, valid, errValidate
}

func inventoryChatGPTWebUsageCleanupDirectory(
	path string,
	expectedID string,
	fileLockSupported bool,
) (int, int64, bool, bool, error) {
	if fileLockSupported {
		return inspectChatGPTWebUsageCleanupDirectory(path, expectedID)
	}
	root, entries, valid, errOpen := openChatGPTWebUsageCleanupRoot(path, nil, expectedID)
	if root != nil {
		_ = root.Close()
	}
	if errOpen != nil || !valid {
		return 0, 0, false, valid, errOpen
	}
	files, bytes := countChatGPTWebUsageFiles(entries)
	return files, bytes, false, true, nil
}

func inspectChatGPTWebUsageCacheDirectory(
	path string,
	expectedID string,
) (int, int64, chatGPTWebUsageCacheOwnerManifest, bool, bool, error) {
	root, directoryInfo, files, bytes, manifest, valid, errOpen := openValidatedChatGPTWebUsageCacheRoot(
		path,
		expectedID,
	)
	if errOpen != nil || !valid {
		return files, bytes, manifest, false, valid, errOpen
	}
	defer func() { _ = root.Close() }()
	lockFile, errOpen := root.OpenFile(chatGPTWebUsageCacheOwnerLockName, os.O_RDWR, 0)
	if errOpen != nil {
		return 0, 0, manifest, false, false, errOpen
	}
	locked, errLock := lockChatGPTWebUsageFile(lockFile, true)
	if errLock != nil {
		_ = lockFile.Close()
		return 0, 0, manifest, false, false, errLock
	}
	if !locked {
		_ = lockFile.Close()
		return files, bytes, manifest, true, true, nil
	}
	_, currentFiles, currentBytes, currentManifest, currentValid, errValidate :=
		validateChatGPTWebUsageCacheRoot(root, expectedID)
	if errValidate != nil || !currentValid || !chatGPTWebUsageCachePathMatches(path, directoryInfo) {
		_ = unlockChatGPTWebUsageFile(lockFile)
		_ = lockFile.Close()
		if errValidate != nil {
			return currentFiles, currentBytes, currentManifest, false, false, errValidate
		}
		return currentFiles, currentBytes, currentManifest, false, false,
			errors.New("usage cache directory changed while checking ownership")
	}
	_ = unlockChatGPTWebUsageFile(lockFile)
	_ = lockFile.Close()
	return currentFiles, currentBytes, currentManifest, false, true, nil
}

func inspectChatGPTWebUsageCleanupDirectory(path, expectedID string) (int, int64, bool, bool, error) {
	root, entries, valid, errOpen := openChatGPTWebUsageCleanupRoot(path, nil, expectedID)
	if errOpen != nil || !valid {
		return 0, 0, false, valid, errOpen
	}
	defer func() { _ = root.Close() }()
	files, bytes := countChatGPTWebUsageFiles(entries)
	lockPresent := false
	for _, entry := range entries {
		if entry.Name() == chatGPTWebUsageCacheOwnerLockName {
			lockPresent = true
			break
		}
	}
	if !lockPresent {
		return files, bytes, false, true, nil
	}
	lockFile, errLockFile := root.OpenFile(chatGPTWebUsageCacheOwnerLockName, os.O_RDWR, 0)
	if errLockFile != nil {
		return 0, 0, false, false, errLockFile
	}
	locked, errLock := lockChatGPTWebUsageFile(lockFile, true)
	if errLock != nil {
		_ = lockFile.Close()
		return 0, 0, false, false, errLock
	}
	if !locked {
		_ = lockFile.Close()
		return files, bytes, true, true, nil
	}
	_ = unlockChatGPTWebUsageFile(lockFile)
	_ = lockFile.Close()
	return files, bytes, false, true, nil
}

func validateChatGPTWebUsageCacheDirectory(
	path string,
	expectedID string,
) (int, int64, chatGPTWebUsageCacheOwnerManifest, bool, error) {
	root, _, files, bytes, manifest, valid, errOpen := openValidatedChatGPTWebUsageCacheRoot(
		path,
		expectedID,
	)
	if root != nil {
		_ = root.Close()
	}
	return files, bytes, manifest, valid, errOpen
}

func openValidatedChatGPTWebUsageCacheRoot(
	path string,
	expectedID string,
) (*os.Root, fs.FileInfo, int, int64, chatGPTWebUsageCacheOwnerManifest, bool, error) {
	var manifest chatGPTWebUsageCacheOwnerManifest
	root, errRoot := os.OpenRoot(path)
	if errRoot != nil {
		return nil, nil, 0, 0, manifest, false, errRoot
	}
	info, files, bytes, manifest, valid, errValidate := validateChatGPTWebUsageCacheRoot(root, expectedID)
	if errValidate != nil || !valid || !chatGPTWebUsageCachePathMatches(path, info) {
		_ = root.Close()
		if errValidate != nil {
			return nil, info, files, bytes, manifest, false, errValidate
		}
		return nil, info, files, bytes, manifest, false,
			errors.New("usage cache directory changed while opening")
	}
	return root, info, files, bytes, manifest, true, nil
}

func validateChatGPTWebUsageCacheRoot(
	root *os.Root,
	expectedID string,
) (fs.FileInfo, int, int64, chatGPTWebUsageCacheOwnerManifest, bool, error) {
	var manifest chatGPTWebUsageCacheOwnerManifest
	if root == nil {
		return nil, 0, 0, manifest, false, errors.New("usage cache directory is unavailable")
	}
	info, errInfo := root.Lstat(".")
	if errInfo != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return info, 0, 0, manifest, false, errInfo
	}
	entries, errRead := fs.ReadDir(root.FS(), ".")
	if errRead != nil {
		return info, 0, 0, manifest, false, errRead
	}
	lockPresent := false
	manifestPresent := false
	files := 0
	var bytes int64
	for _, entry := range entries {
		entryInfo, errEntry := root.Lstat(entry.Name())
		if errEntry != nil || entryInfo.Mode()&os.ModeSymlink != 0 || !entryInfo.Mode().IsRegular() {
			return info, 0, 0, manifest, false, errEntry
		}
		switch entry.Name() {
		case chatGPTWebUsageCacheOwnerLockName:
			lockPresent = true
		case chatGPTWebUsageCacheOwnerManifestName:
			manifestPresent = true
		case chatGPTWebUsageCacheOrphanMarkerName:
			if entryInfo.Size() != 0 {
				return info, 0, 0, manifest, false, nil
			}
		default:
			if !chatGPTWebUsageCacheFilePattern.MatchString(entry.Name()) {
				return info, 0, 0, manifest, false, nil
			}
			files++
			bytes += entryInfo.Size()
		}
	}
	if !lockPresent || !manifestPresent {
		return info, 0, 0, manifest, false, nil
	}
	manifest, errManifest := readChatGPTWebUsageCacheOwnerManifestFromRoot(root)
	if errManifest != nil {
		return info, 0, 0, manifest, false, errManifest
	}
	if manifest.Version != chatGPTWebUsageCacheOwnerVersion ||
		manifest.InstanceID != expectedID ||
		manifest.CreatedAt.IsZero() {
		return info, 0, 0, manifest, false, nil
	}
	return info, files, bytes, manifest, true, nil
}

func chatGPTWebUsageCachePathMatches(path string, expected fs.FileInfo) bool {
	if expected == nil {
		return false
	}
	info, errInfo := os.Lstat(path)
	return errInfo == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0 &&
		os.SameFile(expected, info)
}

func readChatGPTWebUsageCacheOwnerManifest(path string) (chatGPTWebUsageCacheOwnerManifest, error) {
	root, errRoot := os.OpenRoot(path)
	if errRoot != nil {
		return chatGPTWebUsageCacheOwnerManifest{}, errRoot
	}
	defer func() { _ = root.Close() }()
	return readChatGPTWebUsageCacheOwnerManifestFromRoot(root)
}

func readChatGPTWebUsageCacheOwnerManifestFromRoot(root *os.Root) (chatGPTWebUsageCacheOwnerManifest, error) {
	var manifest chatGPTWebUsageCacheOwnerManifest
	if root == nil {
		return manifest, errors.New("usage cache owner root is unavailable")
	}
	data, errRead := root.ReadFile(chatGPTWebUsageCacheOwnerManifestName)
	if errRead != nil {
		return manifest, errRead
	}
	if len(data) > 4096 {
		return manifest, errors.New("usage cache owner manifest is too large")
	}
	if errDecode := json.Unmarshal(data, &manifest); errDecode != nil {
		return manifest, errDecode
	}
	return manifest, nil
}
