package helps

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	chatGPTWebUsageCacheDirectoryPrefix       = "cli-proxy-api-chatgpt-web-usage-v2-"
	chatGPTWebUsageCacheLegacyDirectoryPrefix = "cli-proxy-api-chatgpt-web-usage-"
	chatGPTWebUsageCacheOwnerManifestName     = ".owner.json"
	chatGPTWebUsageCacheOwnerLockName         = ".owner.lock"
	chatGPTWebUsageCacheOrphanMarkerName      = ".orphaned"
	chatGPTWebUsageCacheCleanupMarkerName     = ".cleanup"
	chatGPTWebUsageCacheCleanupPrefix         = ".cli-proxy-api-chatgpt-web-usage-delete-"
	chatGPTWebUsageCacheOwnerVersion          = 2
)

var (
	chatGPTWebUsageCacheDirectoryPattern = regexp.MustCompile(`^cli-proxy-api-chatgpt-web-usage-v2-([0-9a-f]{32})$`)
	chatGPTWebUsageCacheCleanupPattern   = regexp.MustCompile(`^\.cli-proxy-api-chatgpt-web-usage-delete-([0-9a-f]{32})-([0-9a-f]{32})$`)
	chatGPTWebUsageCacheLegacyPattern    = regexp.MustCompile(`^cli-proxy-api-chatgpt-web-usage-[0-9]+$`)
	chatGPTWebUsageCacheFilePattern      = regexp.MustCompile(`^usage-(?:[0-9]+|[0-9a-f]{32})\.bin$`)
)

type chatGPTWebUsageCacheOwnerManifest struct {
	Version          int       `json:"version"`
	InstanceID       string    `json:"instance_id"`
	PID              int       `json:"pid"`
	ProcessStartedAt time.Time `json:"process_started_at"`
	CreatedAt        time.Time `json:"created_at"`
}

type chatGPTWebUsageCacheOwnedDirectory struct {
	instanceID string
	base       string
	path       string
	baseInfo   fs.FileInfo
	info       fs.FileInfo
	lockFile   *os.File
	root       *os.Root
	references int
	invalid    bool
}

type chatGPTWebUsageCacheCleanupResult struct {
	orphanDirectories int
	orphanFiles       int
	orphanBytes       int64
	legacyDirectories int
	legacyFiles       int
	legacyBytes       int64
	cleanupCount      uint64
	cleanupErrors     uint64
	cleanedAt         time.Time
}

func (cache *ChatGPTWebUsageCache) Prepare(configuredPath string, retention time.Duration) error {
	if cache == nil {
		return errors.New("chatgpt web usage cache is unavailable")
	}
	if retention < 0 {
		retention = 0
	}
	cache.mu.Lock()
	if cache.closed {
		cache.mu.Unlock()
		return errors.New("chatgpt web usage cache is closed")
	}
	if cache.cleanupPrepared {
		cache.mu.Unlock()
		return nil
	}
	cache.mu.Unlock()

	_, errPrepare, _ := cache.prepareGroup.Do("startup", func() (any, error) {
		cache.mu.Lock()
		if cache.closed {
			cache.mu.Unlock()
			return nil, errors.New("chatgpt web usage cache is closed")
		}
		if cache.cleanupPrepared {
			cache.mu.Unlock()
			return nil, nil
		}
		cache.mu.Unlock()
		base, errBase := prepareChatGPTWebUsageCacheBase(configuredPath)
		if errBase != nil {
			cache.recordUsageCacheCleanupError()
			return nil, errBase
		}
		result, errCleanup := cleanupChatGPTWebUsageCacheBase(base, retention, time.Now())
		cache.applyUsageCacheCleanupResult(base, result)
		if errCleanup != nil {
			return nil, errCleanup
		}
		cache.mu.Lock()
		if !cache.closed {
			cache.cleanupPrepared = true
		}
		cache.mu.Unlock()
		return nil, nil
	})
	return errPrepare
}

func (cache *ChatGPTWebUsageCache) prepareUsageCacheBase(
	configuredPath string,
	retention time.Duration,
) (string, error) {
	base, errBase := prepareChatGPTWebUsageCacheBase(configuredPath)
	if errBase != nil {
		return "", errBase
	}
	if errPrepare := cache.Prepare(configuredPath, retention); errPrepare != nil {
		return "", errPrepare
	}
	if errInventory := cache.ensureUsageCacheBaseInventory(base); errInventory != nil {
		return "", errInventory
	}
	return base, nil
}

func (cache *ChatGPTWebUsageCache) ensureUsageCacheBaseInventory(base string) error {
	if cache == nil {
		return errors.New("chatgpt web usage cache is unavailable")
	}
	base = filepath.Clean(base)
	cache.mu.Lock()
	if _, inventoried := cache.inventoriedBases[base]; inventoried &&
		chatGPTWebUsageCachePathMatches(base, cache.inventoryBaseInfo[base]) {
		cache.mu.Unlock()
		return nil
	}
	delete(cache.inventoriedBases, base)
	delete(cache.inventoryBaseInfo, base)
	delete(cache.inventoryByBase, base)
	delete(cache.retainedOrphanBytes, base)
	cache.recomputeUsageCacheInventoryStatsLocked()
	if cache.closed {
		cache.mu.Unlock()
		return errors.New("chatgpt web usage cache is closed")
	}
	cache.mu.Unlock()

	_, errInventory, _ := cache.prepareGroup.Do("inventory:"+base, func() (any, error) {
		cache.mu.Lock()
		if _, inventoried := cache.inventoriedBases[base]; inventoried &&
			chatGPTWebUsageCachePathMatches(base, cache.inventoryBaseInfo[base]) {
			cache.mu.Unlock()
			return nil, nil
		}
		if cache.closed {
			cache.mu.Unlock()
			return nil, errors.New("chatgpt web usage cache is closed")
		}
		cache.mu.Unlock()
		infoBefore, errInfoBefore := os.Lstat(base)
		if errInfoBefore != nil || !infoBefore.IsDir() || infoBefore.Mode()&os.ModeSymlink != 0 {
			if errInfoBefore != nil {
				return nil, errInfoBefore
			}
			return nil, errors.New("usage cache base directory changed before inventory")
		}
		result, errScan := inventoryChatGPTWebUsageCacheBase(base)
		if errScan != nil {
			return nil, errScan
		}
		if !chatGPTWebUsageCachePathMatches(base, infoBefore) {
			return nil, errors.New("usage cache base directory changed during inventory")
		}
		cache.applyUsageCacheCleanupResult(base, result)
		cache.mu.Lock()
		if !cache.closed {
			if cache.inventoriedBases == nil {
				cache.inventoriedBases = make(map[string]struct{})
			}
			cache.inventoriedBases[base] = struct{}{}
			if cache.inventoryBaseInfo == nil {
				cache.inventoryBaseInfo = make(map[string]fs.FileInfo)
			}
			cache.inventoryBaseInfo[base] = infoBefore
		}
		cache.mu.Unlock()
		return nil, nil
	})
	return errInventory
}

func (cache *ChatGPTWebUsageCache) ensureUsageCacheBaseInventoryForOwned(
	owned *chatGPTWebUsageCacheOwnedDirectory,
) error {
	if cache == nil || owned == nil || owned.baseInfo == nil {
		return errors.New("usage cache directory is unavailable")
	}
	base := filepath.Clean(owned.base)
	cache.mu.Lock()
	inventoryInfo := cache.inventoryBaseInfo[base]
	if _, inventoried := cache.inventoriedBases[base]; inventoried &&
		inventoryInfo != nil && os.SameFile(inventoryInfo, owned.baseInfo) {
		cache.mu.Unlock()
		return nil
	}
	delete(cache.inventoriedBases, base)
	delete(cache.inventoryBaseInfo, base)
	delete(cache.inventoryByBase, base)
	delete(cache.retainedOrphanBytes, base)
	cache.recomputeUsageCacheInventoryStatsLocked()
	cache.mu.Unlock()
	if errInventory := cache.ensureUsageCacheBaseInventory(base); errInventory != nil {
		return errInventory
	}
	cache.mu.Lock()
	inventoryInfo = cache.inventoryBaseInfo[base]
	cache.mu.Unlock()
	if inventoryInfo == nil || !os.SameFile(inventoryInfo, owned.baseInfo) {
		return errors.New("usage cache base directory changed between inventory and ownership")
	}
	return nil
}

func (cache *ChatGPTWebUsageCache) ensureOwnedUsageCacheDirectory(
	configuredPath string,
	retention time.Duration,
) (string, error) {
	if !cache.beginUsageCacheOwnershipOperation() {
		return "", errors.New("chatgpt web usage cache is closed")
	}
	defer cache.ownershipWG.Done()
	owned, errOwned := cache.getOwnedUsageCacheDirectory(configuredPath, retention, false)
	if errOwned != nil {
		return "", errOwned
	}
	return owned.path, nil
}

func (cache *ChatGPTWebUsageCache) acquireOwnedUsageCacheDirectory(
	configuredPath string,
	retention time.Duration,
) (*chatGPTWebUsageCacheOwnedDirectory, error) {
	return cache.getOwnedUsageCacheDirectory(configuredPath, retention, true)
}

func (cache *ChatGPTWebUsageCache) getOwnedUsageCacheDirectory(
	configuredPath string,
	retention time.Duration,
	acquire bool,
) (*chatGPTWebUsageCacheOwnedDirectory, error) {
	base, errBase := cache.prepareUsageCacheBase(configuredPath, retention)
	if errBase != nil {
		return nil, errBase
	}
	cache.mu.Lock()
	if cache.closed {
		cache.mu.Unlock()
		return nil, errors.New("chatgpt web usage cache is closed")
	}
	if owned := cache.ownedDirectories[base]; owned != nil {
		if owned.invalid {
			cache.mu.Unlock()
			return nil, errors.New("chatgpt web usage cache directory is being replaced")
		}
		retired := cache.activateOwnedUsageCacheDirectoryLocked(base, owned, acquire)
		cache.scheduleRetiredOwnedUsageCacheDirectoriesLocked(retired)
		cache.mu.Unlock()
		cache.removeRetiredOwnedUsageCacheDirectories(retired)
		return owned, nil
	}
	cache.mu.Unlock()

	candidate, errCreate := createChatGPTWebUsageCacheOwnedDirectory(base, cache.startedAt)
	if errCreate != nil {
		return nil, errCreate
	}
	cache.mu.Lock()
	if cache.closed {
		cache.mu.Unlock()
		_ = cache.removeOwnedUsageCacheDirectory(candidate)
		return nil, errors.New("chatgpt web usage cache is closed")
	}
	owned := cache.ownedDirectories[base]
	if owned == nil {
		owned = candidate
		cache.ownedDirectories[base] = owned
		candidate = nil
	}
	retired := cache.activateOwnedUsageCacheDirectoryLocked(base, owned, acquire)
	if candidate != nil {
		retired = append(retired, candidate)
	}
	cache.scheduleRetiredOwnedUsageCacheDirectoriesLocked(retired)
	cache.mu.Unlock()
	cache.removeRetiredOwnedUsageCacheDirectories(retired)
	return owned, nil
}

func (cache *ChatGPTWebUsageCache) activateOwnedUsageCacheDirectoryLocked(
	base string,
	owned *chatGPTWebUsageCacheOwnedDirectory,
	acquire bool,
) []*chatGPTWebUsageCacheOwnedDirectory {
	if acquire {
		owned.references++
	}
	cache.activeOwnedBase = base
	cache.stats.InstanceDirectory = owned.path
	cache.stats.OwnershipStatus = "owned"
	retired := make([]*chatGPTWebUsageCacheOwnedDirectory, 0)
	for candidateBase, candidate := range cache.ownedDirectories {
		if candidateBase == base || candidate == nil || candidate.references > 0 || cache.closed {
			continue
		}
		delete(cache.ownedDirectories, candidateBase)
		retired = append(retired, candidate)
	}
	return retired
}

func (cache *ChatGPTWebUsageCache) releaseOwnedUsageCacheDirectory(
	owned *chatGPTWebUsageCacheOwnedDirectory,
) {
	if cache == nil || owned == nil {
		return
	}
	var retired *chatGPTWebUsageCacheOwnedDirectory
	cache.mu.Lock()
	if owned.references > 0 {
		owned.references--
	}
	if !cache.closed && owned.references == 0 && (owned.invalid || owned.base != cache.activeOwnedBase) &&
		cache.ownedDirectories[owned.base] == owned {
		delete(cache.ownedDirectories, owned.base)
		retired = owned
		cache.scheduleRetiredOwnedUsageCacheDirectoriesLocked(
			[]*chatGPTWebUsageCacheOwnedDirectory{retired},
		)
	}
	cache.mu.Unlock()
	cache.removeRetiredOwnedUsageCacheDirectories([]*chatGPTWebUsageCacheOwnedDirectory{retired})
}

func (cache *ChatGPTWebUsageCache) invalidateOwnedUsageCacheDirectory(
	owned *chatGPTWebUsageCacheOwnedDirectory,
) {
	if cache == nil || owned == nil {
		return
	}
	var retired *chatGPTWebUsageCacheOwnedDirectory
	cache.mu.Lock()
	owned.invalid = true
	if cache.activeOwnedBase == owned.base {
		cache.activeOwnedBase = ""
		cache.stats.InstanceDirectory = ""
		cache.stats.OwnershipStatus = "unavailable"
	}
	if owned.references == 0 && cache.ownedDirectories[owned.base] == owned {
		delete(cache.ownedDirectories, owned.base)
		retired = owned
		cache.scheduleRetiredOwnedUsageCacheDirectoriesLocked(
			[]*chatGPTWebUsageCacheOwnedDirectory{retired},
		)
	}
	cache.mu.Unlock()
	cache.removeRetiredOwnedUsageCacheDirectories([]*chatGPTWebUsageCacheOwnedDirectory{retired})
}

func (cache *ChatGPTWebUsageCache) scheduleRetiredOwnedUsageCacheDirectoriesLocked(
	ownedDirectories []*chatGPTWebUsageCacheOwnedDirectory,
) {
	for _, owned := range ownedDirectories {
		if owned != nil {
			cache.retireWG.Add(1)
		}
	}
}

func (cache *ChatGPTWebUsageCache) removeRetiredOwnedUsageCacheDirectories(
	ownedDirectories []*chatGPTWebUsageCacheOwnedDirectory,
) {
	for _, owned := range ownedDirectories {
		if owned == nil {
			continue
		}
		func() {
			defer cache.retireWG.Done()
			if errRemove := cache.removeOwnedUsageCacheDirectory(owned); errRemove != nil {
				cache.recordUsageCacheCleanupError()
			}
		}()
	}
}

func (cache *ChatGPTWebUsageCache) removeOwnedUsageCacheDirectory(
	owned *chatGPTWebUsageCacheOwnedDirectory,
) error {
	remove := cache.removeOwnedDirectory
	if remove == nil {
		remove = removeChatGPTWebUsageCacheOwnedDirectory
	}
	return remove(owned)
}

func prepareChatGPTWebUsageCacheBase(configuredPath string) (string, error) {
	base := chatGPTWebUsageCacheResourcePath(configuredPath)
	if strings.TrimSpace(configuredPath) != "" {
		if errMkdir := os.MkdirAll(base, 0o700); errMkdir != nil {
			return "", errMkdir
		}
	}
	info, errInfo := os.Stat(base)
	if errInfo != nil {
		return "", errInfo
	}
	if !info.IsDir() {
		return "", fmt.Errorf("usage cache path is not a directory")
	}
	resolved, errResolved := filepath.EvalSymlinks(base)
	if errResolved != nil {
		return "", errResolved
	}
	return filepath.Clean(resolved), nil
}

func createChatGPTWebUsageCacheOwnedDirectory(
	base string,
	processStartedAt time.Time,
) (*chatGPTWebUsageCacheOwnedDirectory, error) {
	instanceID, errInstanceID := newChatGPTWebUsageCacheRandomID()
	if errInstanceID != nil {
		return nil, errInstanceID
	}
	directoryName := chatGPTWebUsageCacheDirectoryPrefix + instanceID
	path := filepath.Join(base, directoryName)
	baseRoot, errBaseRoot := os.OpenRoot(base)
	if errBaseRoot != nil {
		return nil, errBaseRoot
	}
	closeBaseRoot := true
	defer func() {
		if closeBaseRoot {
			_ = baseRoot.Close()
		}
	}()
	baseInfo, errBaseInfo := baseRoot.Lstat(".")
	if errBaseInfo != nil || !baseInfo.IsDir() || baseInfo.Mode()&os.ModeSymlink != 0 {
		if errBaseInfo != nil {
			return nil, errBaseInfo
		}
		return nil, errors.New("usage cache base directory changed during creation")
	}
	if errMkdir := baseRoot.Mkdir(directoryName, 0o700); errMkdir != nil {
		return nil, errMkdir
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = baseRoot.RemoveAll(directoryName)
		}
	}()

	root, errRoot := baseRoot.OpenRoot(directoryName)
	if errRoot != nil {
		return nil, errRoot
	}
	closeRoot := true
	defer func() {
		if closeRoot {
			_ = root.Close()
		}
	}()
	info, errInfo := root.Lstat(".")
	if errInfo != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		if errInfo != nil {
			return nil, errInfo
		}
		return nil, errors.New("usage cache instance directory changed during creation")
	}

	lockFile, errOpen := root.OpenFile(
		chatGPTWebUsageCacheOwnerLockName,
		os.O_RDWR|os.O_CREATE,
		0o600,
	)
	if errOpen != nil {
		return nil, errOpen
	}
	locked, errLock := lockChatGPTWebUsageFile(lockFile, false)
	if errLock != nil || !locked {
		_ = lockFile.Close()
		if errLock != nil {
			return nil, errLock
		}
		return nil, errors.New("usage cache owner lock was not acquired")
	}
	closeLock := true
	defer func() {
		if closeLock {
			_ = unlockChatGPTWebUsageFile(lockFile)
			_ = lockFile.Close()
		}
	}()

	now := time.Now().UTC()
	manifest := chatGPTWebUsageCacheOwnerManifest{
		Version:          chatGPTWebUsageCacheOwnerVersion,
		InstanceID:       instanceID,
		PID:              os.Getpid(),
		ProcessStartedAt: processStartedAt.UTC(),
		CreatedAt:        now,
	}
	data, errMarshal := json.Marshal(manifest)
	if errMarshal != nil {
		return nil, errMarshal
	}
	if errWrite := root.WriteFile(chatGPTWebUsageCacheOwnerManifestName, data, 0o600); errWrite != nil {
		return nil, errWrite
	}
	rootInfo, errRootInfo := root.Lstat(".")
	if errRootInfo != nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 ||
		!os.SameFile(info, rootInfo) {
		if errRootInfo != nil {
			return nil, errRootInfo
		}
		return nil, errors.New("usage cache instance directory changed while opening")
	}
	currentBaseInfo, errCurrentBaseInfo := os.Lstat(base)
	if errCurrentBaseInfo != nil || !currentBaseInfo.IsDir() ||
		currentBaseInfo.Mode()&os.ModeSymlink != 0 || !os.SameFile(baseInfo, currentBaseInfo) {
		if errCurrentBaseInfo != nil {
			return nil, errCurrentBaseInfo
		}
		return nil, errors.New("usage cache base directory changed while opening")
	}
	_ = baseRoot.Close()
	closeBaseRoot = false
	cleanup = false
	closeLock = false
	closeRoot = false
	return &chatGPTWebUsageCacheOwnedDirectory{
		instanceID: instanceID,
		base:       base,
		path:       path,
		baseInfo:   baseInfo,
		info:       info,
		lockFile:   lockFile,
		root:       root,
	}, nil
}

func (owned *chatGPTWebUsageCacheOwnedDirectory) pathIdentityCurrent() bool {
	if owned == nil || owned.root == nil || owned.baseInfo == nil || owned.info == nil {
		return false
	}
	rootInfo, errRootInfo := owned.root.Lstat(".")
	if errRootInfo != nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 ||
		!os.SameFile(owned.info, rootInfo) {
		return false
	}
	pathInfo, errPathInfo := os.Lstat(owned.path)
	if errPathInfo != nil || !pathInfo.IsDir() || pathInfo.Mode()&os.ModeSymlink != 0 ||
		!os.SameFile(owned.info, pathInfo) {
		return false
	}
	baseInfo, errBaseInfo := os.Lstat(owned.base)
	return errBaseInfo == nil && baseInfo.IsDir() && baseInfo.Mode()&os.ModeSymlink == 0 &&
		os.SameFile(owned.baseInfo, baseInfo)
}
