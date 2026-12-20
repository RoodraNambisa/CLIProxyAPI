package helps

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/systemmetrics"
	"golang.org/x/sync/singleflight"
)

const (
	chatGPTWebUsageRecordChunkBytes      = 64 << 10
	chatGPTWebUsageTokenizerOverlapBytes = 8 << 10
	chatGPTWebUsageResourceProbeAttempts = 3
)

// ChatGPTWebUsageCacheOptions is an immutable per-request cache configuration.
type ChatGPTWebUsageCacheOptions struct {
	Enabled                  bool
	DiskThresholdBytes       int64
	MaxDiskBytes             int64
	ResourceGuardEnabled     bool
	MinAvailableDiskBytes    int64
	MaxFilesystemUsedPercent int
	Path                     string
	OrphanRetention          time.Duration
	AutoOutputQuality        string
}

// ChatGPTWebUsageCacheSnapshot reports active storage and cumulative outcomes.
type ChatGPTWebUsageCacheSnapshot struct {
	ActiveMemoryEntries    int        `json:"active_memory_entries"`
	ActiveMemoryBytes      int64      `json:"active_memory_bytes"`
	ActiveDiskEntries      int        `json:"active_disk_entries"`
	ActiveDiskBytes        int64      `json:"active_disk_bytes"`
	PeakDiskBytes          int64      `json:"peak_disk_bytes"`
	SuccessfulCalculations uint64     `json:"successful_calculations"`
	FailedDiscards         uint64     `json:"failed_discards"`
	CapacityRejections     uint64     `json:"capacity_rejections"`
	ResourceRejections     uint64     `json:"resource_rejections"`
	WriteErrors            uint64     `json:"write_errors"`
	InstanceDirectory      string     `json:"instance_directory"`
	OwnershipStatus        string     `json:"ownership_status"`
	OrphanDirectoryCount   int        `json:"orphan_directory_count"`
	OrphanFileCount        int        `json:"orphan_file_count"`
	OrphanBytes            int64      `json:"orphan_bytes"`
	LegacyDirectoryCount   int        `json:"legacy_directory_count"`
	LegacyFileCount        int        `json:"legacy_file_count"`
	LegacyBytes            int64      `json:"legacy_bytes"`
	CleanupCount           uint64     `json:"cleanup_count"`
	CleanupErrors          uint64     `json:"cleanup_errors"`
	LastCleanupAt          *time.Time `json:"last_cleanup_at"`
	RetainedOrphanBytes    int64      `json:"retained_orphan_bytes"`
}

// ChatGPTWebUsageCacheError identifies a local cache failure before upstream generation starts.
type ChatGPTWebUsageCacheError struct {
	Code    string
	Message string
}

func (err *ChatGPTWebUsageCacheError) Error() string {
	if err == nil {
		return "chatgpt web usage cache unavailable"
	}
	return err.Message
}

type chatGPTWebUsageTextRecord struct {
	separator bool
	text      string
}

type chatGPTWebUsageResourceState struct {
	snapshot      systemmetrics.FilesystemSnapshot
	reservedBytes int64
	pendingBytes  int64
}

type chatGPTWebUsageFilesystemProbe struct {
	snapshot         systemmetrics.FilesystemSnapshot
	resourceStateKey string
	generation       uint64
}

// ChatGPTWebUsageImage describes one decoded image without retaining its payload.
type ChatGPTWebUsageImage struct {
	Model     string
	Detail    string
	Use       string
	Width     int
	Height    int
	Quality   string
	Animation ChatGPTWebImageAnimation
}

// ChatGPTWebUsageCache owns compact per-request accounting projections.
type ChatGPTWebUsageCache struct {
	mu                   sync.Mutex
	resourceMu           sync.Mutex
	createWG             sync.WaitGroup
	ownershipWG          sync.WaitGroup
	retireWG             sync.WaitGroup
	handles              map[*ChatGPTWebUsageProjection]struct{}
	ownedDirectories     map[string]*chatGPTWebUsageCacheOwnedDirectory
	activeOwnedBase      string
	retainedOrphanBytes  map[string]int64
	inventoryByBase      map[string]chatGPTWebUsageCacheCleanupResult
	inventoriedBases     map[string]struct{}
	inventoryBaseInfo    map[string]fs.FileInfo
	cleanupPrepared      bool
	startedAt            time.Time
	closed               bool
	stats                ChatGPTWebUsageCacheSnapshot
	resourceStates       map[string]*chatGPTWebUsageResourceState
	resourcePathKeys     map[string]string
	resourceGenerations  map[string]uint64
	resourceProbeGroup   singleflight.Group
	prepareGroup         singleflight.Group
	collectFilesystem    func(string) systemmetrics.FilesystemSnapshot
	removeProjectionFile func(*os.Root, string) error
	removeOwnedDirectory func(*chatGPTWebUsageCacheOwnedDirectory) error
	closeOnce            sync.Once
}

// ChatGPTWebUsageProjection retains only data required for hybrid accounting.
type ChatGPTWebUsageProjection struct {
	mu                  sync.Mutex
	manager             *ChatGPTWebUsageCache
	model               string
	autoOutputQuality   string
	imageTool           bool
	precomputeOnRelease bool
	inputPrecomputed    bool
	inputTextTokens     int64
	inputImageTokens    int64
	precomputeErrors    []error
	records             []chatGPTWebUsageTextRecord
	images              []ChatGPTWebUsageImage
	filePath            string
	fileName            string
	ownedDirectory      *chatGPTWebUsageCacheOwnedDirectory
	cacheBase           string
	resourceStateKey    string
	memoryBytes         int64
	diskBytes           int64
	closeOnce           sync.Once
}

// NewChatGPTWebUsageCache creates an empty usage projection manager.
func NewChatGPTWebUsageCache() *ChatGPTWebUsageCache {
	return &ChatGPTWebUsageCache{
		handles:             make(map[*ChatGPTWebUsageProjection]struct{}),
		ownedDirectories:    make(map[string]*chatGPTWebUsageCacheOwnedDirectory),
		retainedOrphanBytes: make(map[string]int64),
		inventoryByBase:     make(map[string]chatGPTWebUsageCacheCleanupResult),
		inventoriedBases:    make(map[string]struct{}),
		inventoryBaseInfo:   make(map[string]fs.FileInfo),
		startedAt:           time.Now(),
		resourceStates:      make(map[string]*chatGPTWebUsageResourceState),
		resourcePathKeys:    make(map[string]string),
		resourceGenerations: make(map[string]uint64),
		collectFilesystem:   systemmetrics.CollectFilesystem,
		removeProjectionFile: func(root *os.Root, name string) error {
			return root.Remove(name)
		},
		removeOwnedDirectory: removeChatGPTWebUsageCacheOwnedDirectory,
	}
}

// NewProjection captures text records without tokenizing them.
func (cache *ChatGPTWebUsageCache) NewProjection(model string, request ChatGPTWebRequest, options ChatGPTWebUsageCacheOptions) (*ChatGPTWebUsageProjection, error) {
	if cache == nil {
		return nil, &ChatGPTWebUsageCacheError{Code: "chatgpt_web_usage_cache_unavailable", Message: "chatgpt web usage cache is unavailable"}
	}
	records := chatGPTWebUsageTextRecords(request)
	memoryBytes, diskBytes := chatGPTWebUsageRecordSizes(records)
	projection := &ChatGPTWebUsageProjection{
		manager:             cache,
		model:               strings.TrimSpace(model),
		autoOutputQuality:   normalizeChatGPTWebOutputQuality(options.AutoOutputQuality),
		imageTool:           request.Image != nil,
		precomputeOnRelease: options.Enabled,
		records:             records,
		memoryBytes:         memoryBytes,
	}
	spill := options.Enabled && options.DiskThresholdBytes > 0 && memoryBytes >= options.DiskThresholdBytes
	projection.precomputeOnRelease = projection.precomputeOnRelease && !spill
	if !spill {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if cache.closed {
			return nil, &ChatGPTWebUsageCacheError{Code: "chatgpt_web_usage_cache_unavailable", Message: "chatgpt web usage cache is closed"}
		}
		cache.handles[projection] = struct{}{}
		cache.stats.ActiveMemoryEntries++
		cache.stats.ActiveMemoryBytes += memoryBytes
		return projection, nil
	}
	if options.MaxDiskBytes <= 0 || diskBytes > options.MaxDiskBytes {
		cache.mu.Lock()
		cache.stats.CapacityRejections++
		cache.mu.Unlock()
		return nil, &ChatGPTWebUsageCacheError{Code: "chatgpt_web_usage_cache_full", Message: "chatgpt web usage cache capacity is exhausted"}
	}
	if !cache.beginUsageCacheOwnershipOperation() {
		return nil, &ChatGPTWebUsageCacheError{Code: "chatgpt_web_usage_cache_unavailable", Message: "chatgpt web usage cache is closed"}
	}
	defer cache.ownershipWG.Done()
	ownedDirectory, errOwned := cache.acquireOwnedUsageCacheDirectory(options.Path, options.OrphanRetention)
	if errOwned != nil {
		cache.mu.Lock()
		cache.stats.WriteErrors++
		cache.mu.Unlock()
		return nil, &ChatGPTWebUsageCacheError{
			Code:    "chatgpt_web_usage_cache_unavailable",
			Message: "chatgpt web usage cache is unavailable",
		}
	}
	releaseOwned := true
	defer func() {
		if releaseOwned {
			cache.releaseOwnedUsageCacheDirectory(ownedDirectory)
		}
	}()
	if errInventory := cache.ensureUsageCacheBaseInventoryForOwned(ownedDirectory); errInventory != nil {
		cache.invalidateOwnedUsageCacheDirectory(ownedDirectory)
		return nil, &ChatGPTWebUsageCacheError{
			Code:    "chatgpt_web_usage_cache_storage_unavailable",
			Message: "chatgpt web usage cache storage changed during inventory",
		}
	}
	resourceStateKey, errReserve := cache.reserveDiskProjectionForOwned(options, ownedDirectory, diskBytes)
	if errReserve != nil {
		if !ownedDirectory.pathIdentityCurrent() {
			cache.invalidateOwnedUsageCacheDirectory(ownedDirectory)
		}
		return nil, errReserve
	}
	defer cache.createWG.Done()
	projection.resourceStateKey = resourceStateKey
	projection.cacheBase = ownedDirectory.base

	if !ownedDirectory.pathIdentityCurrent() {
		cache.rollbackDiskProjection(resourceStateKey, diskBytes)
		cache.invalidateOwnedUsageCacheDirectory(ownedDirectory)
		return nil, &ChatGPTWebUsageCacheError{
			Code:    "chatgpt_web_usage_cache_storage_unavailable",
			Message: "chatgpt web usage cache storage changed during validation",
		}
	}
	fileName, path, errWrite := cache.writeProjectionFile(ownedDirectory, records, diskBytes)
	if errWrite != nil {
		cache.rollbackDiskProjection(resourceStateKey, diskBytes)
		return nil, &ChatGPTWebUsageCacheError{Code: "chatgpt_web_usage_cache_unavailable", Message: "chatgpt web usage cache is unavailable"}
	}
	projection.filePath = path
	projection.fileName = fileName
	projection.ownedDirectory = ownedDirectory
	projection.diskBytes = diskBytes
	projection.records = nil
	projection.memoryBytes = 0
	releaseOwned = false

	cache.mu.Lock()
	if cache.closed {
		cache.stats.ActiveDiskBytes -= diskBytes
		cache.mu.Unlock()
		if errRemove := projection.removeDiskFile(); errRemove != nil && !errors.Is(errRemove, os.ErrNotExist) {
			cache.recordRetainedUsageCacheFile(projection.cacheBase, projection.diskBytes)
		}
		cache.releaseOwnedUsageCacheDirectory(ownedDirectory)
		cache.completeDiskReservation(resourceStateKey, diskBytes)
		return nil, &ChatGPTWebUsageCacheError{Code: "chatgpt_web_usage_cache_unavailable", Message: "chatgpt web usage cache is closed"}
	}
	cache.handles[projection] = struct{}{}
	cache.stats.ActiveDiskEntries++
	if cache.stats.ActiveDiskBytes > cache.stats.PeakDiskBytes {
		cache.stats.PeakDiskBytes = cache.stats.ActiveDiskBytes
	}
	cache.mu.Unlock()
	cache.completeDiskReservation(resourceStateKey, diskBytes)
	return projection, nil
}

func (cache *ChatGPTWebUsageCache) beginUsageCacheOwnershipOperation() bool {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed {
		return false
	}
	cache.ownershipWG.Add(1)
	return true
}

func (cache *ChatGPTWebUsageCache) rollbackDiskProjection(resourceStateKey string, diskBytes int64) {
	cache.mu.Lock()
	cache.stats.ActiveDiskBytes -= diskBytes
	if cache.stats.ActiveDiskBytes < 0 {
		cache.stats.ActiveDiskBytes = 0
	}
	cache.stats.WriteErrors++
	cache.mu.Unlock()
	cache.completeDiskReservation(resourceStateKey, diskBytes)
}

func (cache *ChatGPTWebUsageCache) reserveDiskProjection(options ChatGPTWebUsageCacheOptions, diskBytes int64) error {
	resourcePath := chatGPTWebUsageCacheResourcePath(options.Path)
	_, err := cache.reserveDiskProjectionAtPath(options, resourcePath, resourcePath, diskBytes, nil)
	return err
}

func (cache *ChatGPTWebUsageCache) reserveDiskProjectionAtPath(
	options ChatGPTWebUsageCacheOptions,
	resourcePath string,
	capacityBase string,
	diskBytes int64,
	validateIdentity func() bool,
) (string, error) {
	for range chatGPTWebUsageResourceProbeAttempts {
		if validateIdentity != nil && !validateIdentity() {
			return "", &ChatGPTWebUsageCacheError{
				Code:    "chatgpt_web_usage_cache_storage_unavailable",
				Message: "chatgpt web usage cache storage changed during validation",
			}
		}
		cache.resourceMu.Lock()
		cache.mu.Lock()
		if cache.closed {
			cache.mu.Unlock()
			cache.resourceMu.Unlock()
			return "", &ChatGPTWebUsageCacheError{Code: "chatgpt_web_usage_cache_unavailable", Message: "chatgpt web usage cache is closed"}
		}
		if cache.exceedsMaximumLocked(capacityBase, options.MaxDiskBytes, diskBytes) {
			cache.stats.CapacityRejections++
			cache.mu.Unlock()
			cache.resourceMu.Unlock()
			return "", &ChatGPTWebUsageCacheError{Code: "chatgpt_web_usage_cache_full", Message: "chatgpt web usage cache capacity is exhausted"}
		}
		if !options.ResourceGuardEnabled {
			cache.reserveDiskProjectionLocked(diskBytes)
			cache.mu.Unlock()
			cache.resourceMu.Unlock()
			return "", nil
		}
		if cache.resourceStates == nil {
			cache.resourceStates = make(map[string]*chatGPTWebUsageResourceState)
		}
		if cache.resourcePathKeys == nil {
			cache.resourcePathKeys = make(map[string]string)
		}
		if cache.resourceGenerations == nil {
			cache.resourceGenerations = make(map[string]uint64)
		}
		resourceStateKey := cache.resourcePathKeys[resourcePath]
		state := cache.resourceStates[resourceStateKey]
		if state != nil &&
			state.pendingBytes > 0 &&
			state.snapshot.Status == systemmetrics.FilesystemStatusOK {
			if errResource := chatGPTWebUsageCacheResourceError(
				state.snapshot,
				state.reservedBytes,
				diskBytes,
				options.MinAvailableDiskBytes,
				options.MaxFilesystemUsedPercent,
			); errResource != nil {
				cache.stats.ResourceRejections++
				cache.mu.Unlock()
				cache.resourceMu.Unlock()
				return "", errResource
			}
			cache.reserveDiskProjectionLocked(diskBytes)
			state.reservedBytes += diskBytes
			state.pendingBytes += diskBytes
			cache.mu.Unlock()
			cache.resourceMu.Unlock()
			return resourceStateKey, nil
		}
		delete(cache.resourcePathKeys, resourcePath)
		cache.mu.Unlock()
		cache.resourceMu.Unlock()

		probe := cache.collectFilesystemSnapshot(resourcePath)
		snapshot := probe.snapshot
		resourceStateKey = probe.resourceStateKey
		if validateIdentity != nil && !validateIdentity() {
			return "", &ChatGPTWebUsageCacheError{
				Code:    "chatgpt_web_usage_cache_storage_unavailable",
				Message: "chatgpt web usage cache storage changed during validation",
			}
		}

		cache.resourceMu.Lock()
		cache.mu.Lock()
		if cache.closed {
			cache.mu.Unlock()
			cache.resourceMu.Unlock()
			return "", &ChatGPTWebUsageCacheError{Code: "chatgpt_web_usage_cache_unavailable", Message: "chatgpt web usage cache is closed"}
		}
		if cache.exceedsMaximumLocked(capacityBase, options.MaxDiskBytes, diskBytes) {
			cache.stats.CapacityRejections++
			cache.mu.Unlock()
			cache.resourceMu.Unlock()
			return "", &ChatGPTWebUsageCacheError{Code: "chatgpt_web_usage_cache_full", Message: "chatgpt web usage cache capacity is exhausted"}
		}
		if state = cache.resourceStates[resourceStateKey]; state != nil &&
			state.pendingBytes > 0 &&
			state.snapshot.Status == systemmetrics.FilesystemStatusOK {
			if errResource := chatGPTWebUsageCacheResourceError(
				state.snapshot,
				state.reservedBytes,
				diskBytes,
				options.MinAvailableDiskBytes,
				options.MaxFilesystemUsedPercent,
			); errResource != nil {
				cache.stats.ResourceRejections++
				cache.mu.Unlock()
				cache.resourceMu.Unlock()
				return "", errResource
			}
			cache.reserveDiskProjectionLocked(diskBytes)
			state.reservedBytes += diskBytes
			state.pendingBytes += diskBytes
			cache.resourcePathKeys[resourcePath] = resourceStateKey
			cache.mu.Unlock()
			cache.resourceMu.Unlock()
			return resourceStateKey, nil
		}
		if cache.resourceGenerations[resourceStateKey] != probe.generation {
			cache.mu.Unlock()
			cache.resourceMu.Unlock()
			continue
		}
		if errResource := chatGPTWebUsageCacheResourceError(
			snapshot,
			0,
			diskBytes,
			options.MinAvailableDiskBytes,
			options.MaxFilesystemUsedPercent,
		); errResource != nil {
			cache.stats.ResourceRejections++
			cache.mu.Unlock()
			cache.resourceMu.Unlock()
			return "", errResource
		}
		cache.reserveDiskProjectionLocked(diskBytes)
		cache.resourceStates[resourceStateKey] = &chatGPTWebUsageResourceState{
			snapshot:      snapshot,
			reservedBytes: diskBytes,
			pendingBytes:  diskBytes,
		}
		cache.resourcePathKeys[resourcePath] = resourceStateKey
		cache.mu.Unlock()
		cache.resourceMu.Unlock()
		return resourceStateKey, nil
	}
	cache.mu.Lock()
	cache.stats.ResourceRejections++
	cache.mu.Unlock()
	return "", &ChatGPTWebUsageCacheError{
		Code:    "chatgpt_web_usage_cache_storage_unavailable",
		Message: "chatgpt web usage cache storage capacity changed during validation",
	}
}

func (cache *ChatGPTWebUsageCache) reserveDiskProjectionForOwned(
	options ChatGPTWebUsageCacheOptions,
	owned *chatGPTWebUsageCacheOwnedDirectory,
	diskBytes int64,
) (string, error) {
	if owned == nil {
		return "", &ChatGPTWebUsageCacheError{
			Code:    "chatgpt_web_usage_cache_storage_unavailable",
			Message: "chatgpt web usage cache storage is unavailable",
		}
	}
	return cache.reserveDiskProjectionAtPath(
		options,
		owned.path,
		owned.base,
		diskBytes,
		owned.pathIdentityCurrent,
	)
}

func (cache *ChatGPTWebUsageCache) collectFilesystemSnapshot(resourcePath string) chatGPTWebUsageFilesystemProbe {
	probe, _, _ := cache.resourceProbeGroup.Do(resourcePath, func() (any, error) {
		cache.resourceMu.Lock()
		generations := make(map[string]uint64, len(cache.resourceGenerations))
		for resourceStateKey, generation := range cache.resourceGenerations {
			generations[resourceStateKey] = generation
		}
		cache.resourceMu.Unlock()
		collect := cache.collectFilesystem
		if collect == nil {
			collect = systemmetrics.CollectFilesystem
		}
		snapshot := collect(resourcePath)
		resourceStateKey := chatGPTWebUsageCacheResourceStateKey(snapshot, resourcePath)
		return chatGPTWebUsageFilesystemProbe{
			snapshot:         snapshot,
			resourceStateKey: resourceStateKey,
			generation:       generations[resourceStateKey],
		}, nil
	})
	return probe.(chatGPTWebUsageFilesystemProbe)
}

func (cache *ChatGPTWebUsageCache) reserveDiskProjectionLocked(diskBytes int64) {
	cache.stats.ActiveDiskBytes += diskBytes
	cache.createWG.Add(1)
}

func chatGPTWebUsageCacheExceedsMaximum(
	stats ChatGPTWebUsageCacheSnapshot,
	maxDiskBytes int64,
	requestBytes int64,
) bool {
	if maxDiskBytes <= 0 || requestBytes < 0 || requestBytes > maxDiskBytes {
		return true
	}
	usedBytes := stats.ActiveDiskBytes + stats.RetainedOrphanBytes
	if usedBytes < stats.ActiveDiskBytes {
		return true
	}
	return usedBytes > maxDiskBytes-requestBytes
}

func (cache *ChatGPTWebUsageCache) exceedsMaximumLocked(resourcePath string, maxDiskBytes, requestBytes int64) bool {
	stats := cache.stats
	stats.RetainedOrphanBytes = cache.retainedOrphanBytes[filepath.Clean(resourcePath)]
	return chatGPTWebUsageCacheExceedsMaximum(stats, maxDiskBytes, requestBytes)
}

func (cache *ChatGPTWebUsageCache) completeDiskReservation(resourceStateKey string, diskBytes int64) {
	if cache == nil || resourceStateKey == "" || diskBytes <= 0 {
		return
	}
	cache.resourceMu.Lock()
	defer cache.resourceMu.Unlock()
	state := cache.resourceStates[resourceStateKey]
	if state == nil {
		if mappedKey := cache.resourcePathKeys[resourceStateKey]; mappedKey != "" {
			resourceStateKey = mappedKey
			state = cache.resourceStates[resourceStateKey]
		}
	}
	if state == nil {
		return
	}
	if cache.resourceGenerations == nil {
		cache.resourceGenerations = make(map[string]uint64)
	}
	cache.resourceGenerations[resourceStateKey]++
	state.pendingBytes -= diskBytes
	if state.pendingBytes <= 0 {
		delete(cache.resourceStates, resourceStateKey)
		for resourcePath, mappedKey := range cache.resourcePathKeys {
			if mappedKey == resourceStateKey {
				delete(cache.resourcePathKeys, resourcePath)
			}
		}
	}
}

func chatGPTWebUsageCacheResourcePath(configuredPath string) string {
	path := strings.TrimSpace(configuredPath)
	if path == "" {
		path = os.TempDir()
	}
	if absolutePath, err := filepath.Abs(path); err == nil {
		path = absolutePath
	}
	return filepath.Clean(path)
}

func chatGPTWebUsageCacheResourceStateKey(
	snapshot systemmetrics.FilesystemSnapshot,
	resourcePath string,
) string {
	if filesystemID := strings.TrimSpace(snapshot.FilesystemID); filesystemID != "" {
		return "filesystem:" + filesystemID
	}
	return "path:" + resourcePath
}

func chatGPTWebUsageCacheResourceError(
	snapshot systemmetrics.FilesystemSnapshot,
	pendingBytes int64,
	requestBytes int64,
	minAvailableBytes int64,
	maxUsedPercent int,
) error {
	if snapshot.Status != systemmetrics.FilesystemStatusOK || snapshot.TotalBytes == 0 {
		return &ChatGPTWebUsageCacheError{
			Code:    "chatgpt_web_usage_cache_storage_unavailable",
			Message: "chatgpt web usage cache storage capacity is unavailable",
		}
	}
	requiredBytes := nonNegativeUint64(pendingBytes) + nonNegativeUint64(requestBytes)
	if requiredBytes > snapshot.AvailableBytes ||
		snapshot.AvailableBytes-requiredBytes < nonNegativeUint64(minAvailableBytes) {
		return &ChatGPTWebUsageCacheError{
			Code:    "chatgpt_web_usage_cache_disk_pressure",
			Message: "chatgpt web usage cache disk resource threshold is exceeded",
		}
	}
	if maxUsedPercent > 0 {
		predictedUsedBytes := snapshot.UsedBytes + requiredBytes
		if predictedUsedBytes < snapshot.UsedBytes || predictedUsedBytes > snapshot.TotalBytes {
			predictedUsedBytes = snapshot.TotalBytes
		}
		if float64(predictedUsedBytes)/float64(snapshot.TotalBytes)*100 >= float64(maxUsedPercent) {
			return &ChatGPTWebUsageCacheError{
				Code:    "chatgpt_web_usage_cache_disk_pressure",
				Message: "chatgpt web usage cache disk resource threshold is exceeded",
			}
		}
	}
	return nil
}

func nonNegativeUint64(value int64) uint64 {
	if value <= 0 {
		return 0
	}
	return uint64(value)
}
