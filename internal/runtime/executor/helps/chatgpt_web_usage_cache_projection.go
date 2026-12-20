package helps

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

func chatGPTWebUsageTextRecords(request ChatGPTWebRequest) []chatGPTWebUsageTextRecord {
	segments := chatGPTWebTextTokenSegments(request)
	records := make([]chatGPTWebUsageTextRecord, 0, len(segments))
	for segmentIndex, segment := range segments {
		records = append(records, chatGPTWebUsageTextRecord{
			separator: segmentIndex > 0,
			text:      segment,
		})
	}
	return records
}

func chatGPTWebUsageRecordSizes(records []chatGPTWebUsageTextRecord) (memoryBytes, diskBytes int64) {
	for _, record := range records {
		memoryBytes += int64(len(record.text))
		_ = forEachChatGPTWebUsageRecordChunk(record, func(_ bool, text string) error {
			diskBytes += int64(5 + len(text))
			return nil
		})
	}
	return memoryBytes, diskBytes
}

func forEachChatGPTWebUsageRecordChunk(record chatGPTWebUsageTextRecord, visit func(bool, string) error) error {
	if visit == nil {
		return nil
	}
	firstChunk := true
	for len(record.text) > 0 {
		end := min(len(record.text), chatGPTWebUsageRecordChunkBytes)
		for end < len(record.text) && end > 0 && !isUTF8RuneStart(record.text[end]) {
			end--
		}
		if end == 0 {
			end = min(len(record.text), chatGPTWebUsageRecordChunkBytes)
		}
		if err := visit(record.separator && firstChunk, record.text[:end]); err != nil {
			return err
		}
		firstChunk = false
		record.text = record.text[end:]
	}
	return nil
}

func (cache *ChatGPTWebUsageCache) writeProjectionFile(
	owned *chatGPTWebUsageCacheOwnedDirectory,
	records []chatGPTWebUsageTextRecord,
	estimatedDiskBytes int64,
) (string, string, error) {
	if owned == nil || owned.root == nil || !owned.pathIdentityCurrent() {
		return "", "", errors.New("usage cache directory identity changed before write")
	}
	var (
		file      *os.File
		fileName  string
		errCreate error
	)
	for range 4 {
		randomID, errRandomID := newChatGPTWebUsageCacheRandomID()
		if errRandomID != nil {
			return "", "", errRandomID
		}
		fileName = "usage-" + randomID + ".bin"
		file, errCreate = owned.root.OpenFile(fileName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if errCreate == nil {
			break
		}
		if !errors.Is(errCreate, fs.ErrExist) {
			return "", "", errCreate
		}
	}
	if file == nil {
		return "", "", errCreate
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = file.Close()
			cache.cleanupFailedProjectionFile(owned, fileName, estimatedDiskBytes)
		}
	}()
	if errChmod := file.Chmod(0o600); errChmod != nil {
		return "", "", errChmod
	}
	writer := bufio.NewWriterSize(file, 64<<10)
	var header [5]byte
	for _, record := range records {
		if errChunk := forEachChatGPTWebUsageRecordChunk(record, func(separator bool, text string) error {
			if separator {
				header[0] = 1
			} else {
				header[0] = 0
			}
			binary.BigEndian.PutUint32(header[1:], uint32(len(text)))
			if _, errWrite := writer.Write(header[:]); errWrite != nil {
				return errWrite
			}
			if _, errWrite := io.WriteString(writer, text); errWrite != nil {
				return errWrite
			}
			return nil
		}); errChunk != nil {
			return "", "", errChunk
		}
	}
	if errFlush := writer.Flush(); errFlush != nil {
		return "", "", errFlush
	}
	if errClose := file.Close(); errClose != nil {
		return "", "", errClose
	}
	cleanup = false
	return fileName, filepath.Join(owned.path, fileName), nil
}

func (cache *ChatGPTWebUsageCache) cleanupFailedProjectionFile(
	owned *chatGPTWebUsageCacheOwnedDirectory,
	fileName string,
	estimatedDiskBytes int64,
) {
	if cache == nil || owned == nil || owned.root == nil || fileName == "" {
		return
	}
	remove := cache.removeProjectionFile
	if remove == nil {
		remove = func(root *os.Root, name string) error {
			return root.Remove(name)
		}
	}
	if errRemove := remove(owned.root, fileName); errRemove == nil || errors.Is(errRemove, os.ErrNotExist) {
		return
	}
	retainedBytes := estimatedDiskBytes
	if info, errInfo := owned.root.Lstat(fileName); errInfo == nil && info.Mode().IsRegular() && info.Size() >= 0 {
		retainedBytes = info.Size()
	}
	cache.recordRetainedUsageCacheFile(owned.base, retainedBytes)
}

func (cache *ChatGPTWebUsageCache) recordRetainedUsageCacheFile(base string, bytes int64) {
	if cache == nil {
		return
	}
	if bytes < 0 {
		bytes = 0
	}
	base = filepath.Clean(base)
	cache.mu.Lock()
	cache.retainedOrphanBytes[base] += bytes
	inventory := cache.inventoryByBase[base]
	inventory.orphanDirectories = max(inventory.orphanDirectories, 1)
	inventory.orphanFiles++
	inventory.orphanBytes += bytes
	cache.inventoryByBase[base] = inventory
	cache.stats.CleanupErrors++
	cache.recomputeUsageCacheInventoryStatsLocked()
	cache.mu.Unlock()
}

// AddImage adds a compact image descriptor after upload or download validation.
func (projection *ChatGPTWebUsageProjection) AddImage(image ChatGPTWebUsageImage) {
	if projection == nil || image.Width <= 0 || image.Height <= 0 {
		return
	}
	projection.mu.Lock()
	defer projection.mu.Unlock()
	projection.images = append(projection.images, image)
}

// Model returns the route model captured with the projection.
func (projection *ChatGPTWebUsageProjection) Model() string {
	if projection == nil {
		return ""
	}
	projection.mu.Lock()
	defer projection.mu.Unlock()
	return projection.model
}

// PrecomputeInput converts small in-memory projections to token counts before
// the original request body is released. Disk-backed projections remain lazy.
func (projection *ChatGPTWebUsageProjection) PrecomputeInput() []error {
	if projection == nil {
		return nil
	}
	projection.mu.Lock()
	defer projection.mu.Unlock()
	if !projection.precomputeOnRelease || projection.inputPrecomputed {
		return nil
	}

	inputTextTokens, estimateErrors := projection.countInputTextTokensLocked()
	var inputImageTokens int64
	for _, image := range projection.images {
		inputImageTokens += ChatGPTWebImageTokenCount(image.Model, image.Detail, image.Width, image.Height)
	}
	projection.inputPrecomputed = true
	projection.inputTextTokens = inputTextTokens
	projection.inputImageTokens = inputImageTokens
	projection.precomputeErrors = append([]error(nil), estimateErrors...)
	projection.records = nil
	projection.images = nil
	oldMemoryBytes := projection.memoryBytes
	projection.memoryBytes = 0
	projection.manager.reduceProjectionMemory(projection, oldMemoryBytes)
	return append([]error(nil), estimateErrors...)
}

// Estimate calculates usage from compact records after a successful terminal response.
func (projection *ChatGPTWebUsageProjection) Estimate(outputText string, outputImages []ChatGPTWebUsageImage) (map[string]any, []error) {
	if projection == nil {
		return nil, nil
	}
	projection.mu.Lock()
	defer projection.mu.Unlock()

	var inputTextTokens, outputTextTokens int64
	errorsFound := append([]error(nil), projection.precomputeErrors...)
	if projection.inputPrecomputed {
		inputTextTokens = projection.inputTextTokens
	} else {
		inputTextTokens, errorsFound = projection.countInputTextTokensLocked()
	}
	if outputText != "" {
		encoder, errEncoder := TokenizerForModel(projection.model)
		if errEncoder != nil {
			errorsFound = append(errorsFound, errEncoder)
		} else if count, errCount := encoder.Count(outputText); errCount != nil {
			errorsFound = append(errorsFound, errCount)
		} else {
			outputTextTokens = int64(count)
		}
	}

	inputImageTokens := projection.inputImageTokens
	if !projection.inputPrecomputed {
		for _, image := range projection.images {
			inputImageTokens += ChatGPTWebImageTokenCount(image.Model, image.Detail, image.Width, image.Height)
		}
	}
	var outputImageTokens int64
	for _, image := range outputImages {
		tokens, errCount := ChatGPTWebImageUsageOutputTokenCount(image, projection.autoOutputQuality)
		if errCount != nil {
			errorsFound = append(errorsFound, errCount)
			continue
		}
		outputImageTokens += tokens
	}
	usage := chatGPTWebUsageMap(inputTextTokens, inputImageTokens, outputTextTokens, 0)
	if projection.imageTool {
		usage["tool_usage"] = map[string]any{
			"image_gen": ChatGPTWebImageUsageMap(inputTextTokens, inputImageTokens, 0, outputImageTokens),
		}
	}
	return usage, errorsFound
}

func (projection *ChatGPTWebUsageProjection) countInputTextTokensLocked() (int64, []error) {
	encoder, errEncoder := TokenizerForModel(projection.model)
	if errEncoder != nil {
		return 0, []error{errEncoder}
	}
	countText := func(text string) (int64, error) {
		count, errCount := encoder.Count(text)
		return int64(count), errCount
	}
	var inputTextTokens int64
	if projection.filePath == "" {
		for _, record := range projection.records {
			if record.separator {
				count, errCount := countText("\n")
				if errCount != nil {
					return inputTextTokens, []error{errCount}
				}
				inputTextTokens += count
			}
			count, errCount := countText(record.text)
			if errCount != nil {
				return inputTextTokens, []error{errCount}
			}
			inputTextTokens += count
		}
		return inputTextTokens, nil
	}

	pending := make([]byte, 0, chatGPTWebUsageRecordChunkBytes+chatGPTWebUsageTokenizerOverlapBytes)
	countPending := func(final bool) error {
		if len(pending) == 0 {
			return nil
		}
		ids, tokens, errEncode := encoder.Encode(string(pending))
		if errEncode != nil {
			return errEncode
		}
		if final {
			inputTextTokens += int64(len(ids))
			pending = pending[:0]
			return nil
		}
		cutoff := len(pending) - chatGPTWebUsageTokenizerOverlapBytes
		if cutoff <= 0 {
			return nil
		}
		safeBytes := 0
		safeTokens := 0
		consumedBytes := 0
		for index, token := range tokens {
			consumedBytes += len(token)
			if consumedBytes > cutoff {
				break
			}
			if utf8.Valid(pending[:consumedBytes]) {
				safeBytes = consumedBytes
				safeTokens = index + 1
			}
		}
		if safeBytes == 0 {
			return nil
		}
		inputTextTokens += int64(safeTokens)
		copy(pending, pending[safeBytes:])
		pending = pending[:len(pending)-safeBytes]
		return nil
	}
	errInput := projection.forEachTextRecord(func(separator bool, text string) error {
		if separator {
			if errFlush := countPending(true); errFlush != nil {
				return errFlush
			}
			count, errCount := countText("\n")
			if errCount != nil {
				return errCount
			}
			inputTextTokens += count
		}
		pending = append(pending, text...)
		return countPending(false)
	})
	if errInput != nil {
		return inputTextTokens, []error{errInput}
	}
	if errFlush := countPending(true); errFlush != nil {
		return inputTextTokens, []error{errFlush}
	}
	return inputTextTokens, nil
}

func chatGPTWebUsageMap(inputText, inputImage, outputText, outputImage int64) map[string]any {
	input := inputText + inputImage
	output := outputText + outputImage
	return map[string]any{
		"input_tokens":  input,
		"output_tokens": output,
		"total_tokens":  input + output,
		"input_tokens_details": map[string]any{
			"cached_tokens": 0,
			"text_tokens":   inputText,
			"image_tokens":  inputImage,
		},
		"output_tokens_details": map[string]any{
			"reasoning_tokens": 0,
			"text_tokens":      outputText,
			"image_tokens":     outputImage,
		},
	}
}

// ChatGPTWebImageUsageMap returns the usage shape emitted by the Images API.
func ChatGPTWebImageUsageMap(inputText, inputImage, outputText, outputImage int64) map[string]any {
	input := addChatGPTWebImageUsageTokens(inputText, inputImage)
	output := addChatGPTWebImageUsageTokens(outputText, outputImage)
	return map[string]any{
		"input_tokens":  input,
		"output_tokens": output,
		"total_tokens":  addChatGPTWebImageUsageTokens(input, output),
		"input_tokens_details": map[string]any{
			"text_tokens":  inputText,
			"image_tokens": inputImage,
		},
		"output_tokens_details": map[string]any{
			"text_tokens":  outputText,
			"image_tokens": outputImage,
		},
	}
}

func addChatGPTWebImageUsageTokens(left, right int64) int64 {
	if left < 0 {
		left = 0
	}
	if right < 0 {
		right = 0
	}
	const maxInt64 = int64(^uint64(0) >> 1)
	if left > maxInt64-right {
		return maxInt64
	}
	return left + right
}

func (projection *ChatGPTWebUsageProjection) forEachTextRecord(visit func(bool, string) error) error {
	if projection.filePath == "" {
		for _, record := range projection.records {
			if err := visit(record.separator, record.text); err != nil {
				return err
			}
		}
		return nil
	}
	file, errOpen := projection.openDiskFile()
	if errOpen != nil {
		return errOpen
	}
	defer func() { _ = file.Close() }()
	reader := bufio.NewReaderSize(file, 64<<10)
	var header [5]byte
	for {
		_, errRead := io.ReadFull(reader, header[:])
		if errors.Is(errRead, io.EOF) {
			return nil
		}
		if errRead != nil {
			return errRead
		}
		length := int(binary.BigEndian.Uint32(header[1:]))
		if length < 0 || length > chatGPTWebUsageRecordChunkBytes {
			return fmt.Errorf("chatgpt web usage cache record exceeds %d bytes", chatGPTWebUsageRecordChunkBytes)
		}
		data := make([]byte, length)
		if _, errRead = io.ReadFull(reader, data); errRead != nil {
			return errRead
		}
		if errVisit := visit(header[0] == 1, string(data)); errVisit != nil {
			return errVisit
		}
	}
}

// Complete releases projection storage and records a successful calculation.
func (projection *ChatGPTWebUsageProjection) Complete() {
	projection.finish(true)
}

// Discard releases projection storage without running the tokenizer.
func (projection *ChatGPTWebUsageProjection) Discard() {
	projection.finish(false)
}

func (projection *ChatGPTWebUsageProjection) finish(completed bool) {
	if projection == nil || projection.manager == nil {
		return
	}
	projection.closeOnce.Do(func() {
		projection.mu.Lock()
		defer projection.mu.Unlock()
		var removeErr error
		if projection.filePath != "" {
			removeErr = projection.removeDiskFile()
		}
		projection.records = nil
		projection.images = nil
		projection.manager.releaseProjection(projection, completed, removeErr)
	})
}

func (projection *ChatGPTWebUsageProjection) openDiskFile() (*os.File, error) {
	if projection == nil || projection.fileName == "" ||
		projection.ownedDirectory == nil || projection.ownedDirectory.root == nil {
		return nil, errors.New("chatgpt web usage cache file is unavailable")
	}
	return projection.ownedDirectory.root.Open(projection.fileName)
}

func (projection *ChatGPTWebUsageProjection) removeDiskFile() error {
	if projection == nil || projection.fileName == "" ||
		projection.ownedDirectory == nil || projection.ownedDirectory.root == nil {
		return errors.New("chatgpt web usage cache file is unavailable")
	}
	remove := projection.manager.removeProjectionFile
	if remove == nil {
		return projection.ownedDirectory.root.Remove(projection.fileName)
	}
	return remove(projection.ownedDirectory.root, projection.fileName)
}

func (cache *ChatGPTWebUsageCache) reduceProjectionMemory(projection *ChatGPTWebUsageProjection, releasedBytes int64) {
	if cache == nil || releasedBytes <= 0 {
		return
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if _, exists := cache.handles[projection]; !exists || projection.filePath != "" {
		return
	}
	cache.stats.ActiveMemoryBytes -= releasedBytes
	if cache.stats.ActiveMemoryBytes < 0 {
		cache.stats.ActiveMemoryBytes = 0
	}
}

func (cache *ChatGPTWebUsageCache) releaseProjection(
	projection *ChatGPTWebUsageProjection,
	completed bool,
	removeErr error,
) {
	cache.mu.Lock()
	if _, exists := cache.handles[projection]; !exists {
		cache.mu.Unlock()
		return
	}
	delete(cache.handles, projection)
	if projection.filePath != "" {
		cache.stats.ActiveDiskEntries--
		cache.stats.ActiveDiskBytes -= projection.diskBytes
		if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			cache.recordRetainedUsageCacheFileLocked(projection.cacheBase, projection.diskBytes)
		}
	} else {
		cache.stats.ActiveMemoryEntries--
		cache.stats.ActiveMemoryBytes -= projection.memoryBytes
	}
	if completed {
		cache.stats.SuccessfulCalculations++
	} else {
		cache.stats.FailedDiscards++
	}
	cache.mu.Unlock()
	cache.releaseOwnedUsageCacheDirectory(projection.ownedDirectory)
}

func (cache *ChatGPTWebUsageCache) recordRetainedUsageCacheFileLocked(base string, bytes int64) {
	if bytes < 0 {
		bytes = 0
	}
	base = filepath.Clean(base)
	cache.retainedOrphanBytes[base] += bytes
	inventory := cache.inventoryByBase[base]
	inventory.orphanDirectories = max(inventory.orphanDirectories, 1)
	inventory.orphanFiles++
	inventory.orphanBytes += bytes
	cache.inventoryByBase[base] = inventory
	cache.stats.CleanupErrors++
	cache.recomputeUsageCacheInventoryStatsLocked()
}

// Snapshot returns current cache usage and cumulative counters.
func (cache *ChatGPTWebUsageCache) Snapshot() ChatGPTWebUsageCacheSnapshot {
	if cache == nil {
		return ChatGPTWebUsageCacheSnapshot{}
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	return cache.stats
}

// Close prevents new projections and removes all active temporary files.
func (cache *ChatGPTWebUsageCache) Close() {
	if cache == nil {
		return
	}
	cache.closeOnce.Do(func() {
		cache.mu.Lock()
		cache.closed = true
		cache.mu.Unlock()
		cache.ownershipWG.Wait()
		cache.createWG.Wait()
		cache.retireWG.Wait()
		cache.mu.Lock()
		handles := make([]*ChatGPTWebUsageProjection, 0, len(cache.handles))
		for handle := range cache.handles {
			handles = append(handles, handle)
		}
		ownedDirectories := make([]*chatGPTWebUsageCacheOwnedDirectory, 0, len(cache.ownedDirectories))
		for _, owned := range cache.ownedDirectories {
			ownedDirectories = append(ownedDirectories, owned)
		}
		cache.ownedDirectories = make(map[string]*chatGPTWebUsageCacheOwnedDirectory)
		cache.activeOwnedBase = ""
		cache.mu.Unlock()
		for _, handle := range handles {
			handle.Discard()
		}
		for _, owned := range ownedDirectories {
			if errRemove := cache.removeOwnedUsageCacheDirectory(owned); errRemove != nil {
				cache.recordUsageCacheCleanupError()
			}
		}
	})
}

func normalizeChatGPTWebOutputQuality(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "low", "medium", "high":
		return strings.ToLower(strings.TrimSpace(value))
	default:
		return "medium"
	}
}
