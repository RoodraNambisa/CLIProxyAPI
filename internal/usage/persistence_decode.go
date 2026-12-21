package usage

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

// LoadSnapshotFile reads a persisted snapshot from disk.
func LoadSnapshotFile(path string) (StatisticsSnapshot, error) {
	return LoadSnapshotFileContext(context.Background(), path)
}

// LoadSnapshotFileContext loads one snapshot for compatibility callers and
// observes cancellation between reads. Automatic streaming restore uses the
// record-level path below instead of constructing this exported snapshot.
func LoadSnapshotFileContext(ctx context.Context, path string) (StatisticsSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	file, errOpen := os.Open(path)
	if errOpen != nil {
		return StatisticsSnapshot{}, errOpen
	}
	decoder := json.NewDecoder(&contextReader{ctx: ctx, reader: file})
	var first json.RawMessage
	errFirst := decoder.Decode(&first)
	_ = file.Close()
	if errFirst != nil {
		if errFirst == io.EOF {
			return StatisticsSnapshot{}, fmt.Errorf("usage: statistics file is empty")
		}
		return StatisticsSnapshot{}, fmt.Errorf("usage: decode snapshot: %w", errFirst)
	}
	var probe struct {
		ConsumedPending string `json:"consumed_pending"`
		Kind            string `json:"kind"`
		Version         int    `json:"version"`
	}
	if errProbe := json.Unmarshal(first, &probe); errProbe != nil {
		return StatisticsSnapshot{}, fmt.Errorf("usage: decode snapshot header: %w", errProbe)
	}
	if probe.Kind == "header" && probe.Version != StatisticsFileVersion && probe.Version != previousStreamVersion {
		return StatisticsSnapshot{}, fmt.Errorf("usage: unsupported snapshot version %d", probe.Version)
	}
	if probe.Kind != "header" {
		decoded := statisticsFileDecode{}
		if errDecode := json.Unmarshal(first, &decoded); errDecode != nil {
			return StatisticsSnapshot{}, fmt.Errorf("usage: decode legacy snapshot: %w", errDecode)
		}
		if decoded.Version != 0 && decoded.Version != legacyStatisticsVersion {
			return StatisticsSnapshot{}, fmt.Errorf("usage: unsupported snapshot version %d", decoded.Version)
		}
		fileTrailing, errReopen := os.Open(path)
		if errReopen != nil {
			return StatisticsSnapshot{}, errReopen
		}
		defer func() { _ = fileTrailing.Close() }()
		trailingDecoder := json.NewDecoder(&contextReader{ctx: ctx, reader: fileTrailing})
		var ignored json.RawMessage
		if errDecode := trailingDecoder.Decode(&ignored); errDecode != nil {
			return StatisticsSnapshot{}, fmt.Errorf("usage: decode legacy snapshot: %w", errDecode)
		}
		var trailing json.RawMessage
		if errTrailing := trailingDecoder.Decode(&trailing); errTrailing != io.EOF {
			if errTrailing == nil {
				return StatisticsSnapshot{}, fmt.Errorf("usage: snapshot contains trailing JSON data")
			}
			return StatisticsSnapshot{}, fmt.Errorf("usage: decode trailing snapshot data: %w", errTrailing)
		}
		if decoded.Usage != nil {
			return *decoded.Usage, nil
		}
		return decoded.legacySnapshot(), nil
	}

	stats := NewRequestStatistics()
	_, _, errLoad := loadStatisticsFileInto(ctx, path, stats, time.Time{}, false)
	if errLoad != nil {
		return StatisticsSnapshot{}, errLoad
	}
	snapshot := stats.Snapshot()
	if snapshot.TotalRequests == 0 && snapshot.TotalTokens == 0 {
		header := statisticsStreamEnvelope{}
		if errHeader := json.Unmarshal(first, &header); errHeader == nil {
			snapshot.TotalRequests = header.TotalRequests
			snapshot.SuccessCount = header.SuccessCount
			snapshot.FailureCount = header.FailureCount
			snapshot.TotalTokens = header.TotalTokens
		}
	}
	return snapshot, nil
}

func snapshotDetailCount(snapshot StatisticsSnapshot) int {
	count := 0
	for _, apiSnapshot := range snapshot.APIs {
		for _, modelSnapshot := range apiSnapshot.Models {
			count += len(modelSnapshot.Details)
		}
	}
	return count
}

type statisticsFileDecode struct {
	Archive        *UsageArchiveSnapshot  `json:"archive,omitempty"`
	Version        int                    `json:"version"`
	Usage          *StatisticsSnapshot    `json:"usage"`
	TotalRequests  int64                  `json:"total_requests"`
	SuccessCount   int64                  `json:"success_count"`
	FailureCount   int64                  `json:"failure_count"`
	TotalTokens    int64                  `json:"total_tokens"`
	APIs           map[string]APISnapshot `json:"apis"`
	RequestsByDay  map[string]int64       `json:"requests_by_day"`
	RequestsByHour map[string]int64       `json:"requests_by_hour"`
	TokensByDay    map[string]int64       `json:"tokens_by_day"`
	TokensByHour   map[string]int64       `json:"tokens_by_hour"`
}

func (decoded statisticsFileDecode) legacySnapshot() StatisticsSnapshot {
	return StatisticsSnapshot{
		TotalRequests:  decoded.TotalRequests,
		SuccessCount:   decoded.SuccessCount,
		FailureCount:   decoded.FailureCount,
		TotalTokens:    decoded.TotalTokens,
		APIs:           decoded.APIs,
		Archive:        decoded.Archive,
		RequestsByDay:  decoded.RequestsByDay,
		RequestsByHour: decoded.RequestsByHour,
		TokensByDay:    decoded.TokensByDay,
		TokensByHour:   decoded.TokensByHour,
	}
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func loadStatisticsFileInto(ctx context.Context, path string, stats *RequestStatistics, cutoff time.Time, markPersisted bool) (int, MergeResult, error) {
	result := MergeResult{}
	if ctx == nil {
		ctx = context.Background()
	}
	if stats == nil {
		return 0, result, fmt.Errorf("usage: nil statistics restore target")
	}
	file, errOpen := os.Open(path)
	if errOpen != nil {
		return 0, result, errOpen
	}
	defer func() { _ = file.Close() }()
	return decodeStatisticsFile(ctx, file, stats, cutoff, markPersisted, nil)
}

func decodeStatisticsFile(ctx context.Context, file *os.File, stats *RequestStatistics, cutoff time.Time, markPersisted bool, index *pendingIndex) (int, MergeResult, error) {
	var result MergeResult
	decoder := json.NewDecoder(&contextReader{ctx: ctx, reader: file})
	var first json.RawMessage
	if errDecode := decoder.Decode(&first); errDecode != nil {
		if errDecode == io.EOF {
			return 0, result, fmt.Errorf("usage: statistics file is empty")
		}
		return 0, result, fmt.Errorf("usage: decode snapshot: %w", errDecode)
	}
	var probe struct {
		ConsumedPending string `json:"consumed_pending"`
		Kind            string `json:"kind"`
		Version         int    `json:"version"`
	}
	if errProbe := json.Unmarshal(first, &probe); errProbe != nil {
		return 0, result, fmt.Errorf("usage: decode snapshot header: %w", errProbe)
	}
	if probe.Kind == "header" && probe.Version != StatisticsFileVersion && probe.Version != previousStreamVersion {
		return probe.Version, result, fmt.Errorf("usage: unsupported snapshot version %d", probe.Version)
	}
	if probe.Kind == "header" {
		if markPersisted && len(probe.ConsumedPending) == 64 {
			stats.history.consumedPending = probe.ConsumedPending
		}
		var header statisticsStreamEnvelope
		if err := json.Unmarshal(first, &header); err != nil {
			return probe.Version, result, err
		}
		if header.PendingSource != "" || header.PendingMore {
			if markPersisted || !strings.HasSuffix(file.Name(), pendingStatisticsSuffix) {
				return probe.Version, result, fmt.Errorf("usage: unexpected pending stream header")
			}
			result, err := decodePendingStreams(ctx, decoder, stats, cutoff, header, index)
			return probe.Version, result, err
		}
		streamResult, errStream := decodeStatisticsStream(ctx, decoder, stats, cutoff, markPersisted, probe.Version)
		if errStream == nil && streamResult.Added == 0 && streamResult.Skipped == 0 && (header.TotalRequests > 0 || header.TotalTokens > 0) {
			legacy := StatisticsSnapshot{TotalRequests: header.TotalRequests, SuccessCount: header.SuccessCount, FailureCount: header.FailureCount, TotalTokens: header.TotalTokens}
			legacy.restoreLegacyTotals()
			stats.mergeArchiveLocked(legacy.Archive, time.Now().UTC())
			if markPersisted {
				stats.MarkAllPersisted()
			}
		}
		return probe.Version, streamResult, errStream
	}

	decoded := statisticsFileDecode{}
	if errDecode := json.Unmarshal(first, &decoded); errDecode != nil {
		return 0, result, fmt.Errorf("usage: decode legacy snapshot: %w", errDecode)
	}
	if decoded.Version != 0 && decoded.Version != legacyStatisticsVersion {
		return decoded.Version, result, fmt.Errorf("usage: unsupported snapshot version %d", decoded.Version)
	}
	var trailing json.RawMessage
	if errTrailing := decoder.Decode(&trailing); errTrailing != io.EOF {
		if errTrailing == nil {
			return legacyStatisticsVersion, result, fmt.Errorf("usage: snapshot contains trailing JSON data")
		}
		return legacyStatisticsVersion, result, fmt.Errorf("usage: decode trailing snapshot data: %w", errTrailing)
	}
	snapshot := decoded.legacySnapshot()
	if decoded.Usage != nil {
		snapshot = *decoded.Usage
	}
	legacyResult, errMerge := mergePersistedSnapshotRecords(ctx, stats, snapshot, cutoff)
	if errMerge == nil && markPersisted {
		stats.MarkAllPersisted()
	}
	return legacyStatisticsVersion, legacyResult, errMerge
}

func decodeStatisticsStream(ctx context.Context, decoder *json.Decoder, stats *RequestStatistics, cutoff time.Time, markPersisted bool, version int) (MergeResult, error) {
	result, err := decodeStatisticsSection(ctx, decoder, stats, cutoff, version)
	if err == nil {
		err = checkStatisticsStreamEnd(decoder)
	}
	if err == nil && markPersisted {
		stats.MarkAllPersisted()
	}
	return result, err
}

func checkStatisticsStreamEnd(decoder *json.Decoder) error {
	var trailing json.RawMessage
	err := decoder.Decode(&trailing)
	if err == io.EOF {
		return nil
	}
	if err != nil {
		return fmt.Errorf("usage: decode trailing stream data: %w", err)
	}
	return fmt.Errorf("usage: stream snapshot contains data after footer")
}

// A nil target validates an already-owned pending stream for byte-range copying.
func decodeStatisticsSection(ctx context.Context, decoder *json.Decoder, stats *RequestStatistics, cutoff time.Time, version int) (MergeResult, error) {
	result := MergeResult{}
	batch := make([]persistedUsageRecord, 0, statisticsStreamBatchSize)
	var seen, rollups int64
	seenCells := make(map[archiveCellID]struct{})
	now := time.Now().UTC()
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		added, errInsert := insertPersistedUsageBatch(ctx, stats, batch)
		result.Added += added
		batch = batch[:0]
		return errInsert
	}
	for {
		var envelope statisticsStreamEnvelope
		errDecode := decoder.Decode(&envelope)
		if errDecode == io.EOF {
			return result, fmt.Errorf("usage: truncated stream snapshot")
		}
		if errDecode != nil {
			return result, fmt.Errorf("usage: decode stream snapshot: %w", errDecode)
		}
		switch envelope.Kind {
		case "request":
			if envelope.Detail == nil || rollups != 0 {
				return result, fmt.Errorf("usage: stream request record is missing detail")
			}
			seen++
			if stats == nil {
				continue
			}
			if !cutoff.IsZero() && !envelope.Detail.Timestamp.IsZero() && envelope.Detail.Timestamp.Before(cutoff) {
				stats.retirePersistedRecord(envelope.API, envelope.Model, *envelope.Detail, now)
				result.Skipped++
				continue
			}
			batch = append(batch, persistedUsageRecord{API: envelope.API, Model: envelope.Model, Detail: *envelope.Detail})
			if len(batch) >= statisticsStreamBatchSize {
				if errFlush := flush(); errFlush != nil {
					return result, errFlush
				}
			}
		case "archive":
			if version < StatisticsFileVersion || !envelope.Rollup.valid() || rollups >= archiveSeriesLimit+archiveModelOverflowLimit+1+archiveHourCells {
				return result, fmt.Errorf("usage: invalid archive record")
			}
			key := envelope.Rollup.identity()
			if _, exists := seenCells[key]; exists {
				return result, fmt.Errorf("usage: repeated archive row %d", rollups)
			}
			seenCells[key] = struct{}{}
			if errFlush := flush(); errFlush != nil {
				return result, errFlush
			}
			if stats != nil {
				stats.mergePersistedArchive(envelope.Rollup, now)
			}
			rollups++
		case "footer":
			if envelope.Overflow && stats != nil && stats.archive != nil {
				stats.archive.overflow = true
			}
			if envelope.Records != seen || rollups != envelope.Rollups {
				return result, fmt.Errorf("usage: stream snapshot record count mismatch")
			}
			if errFlush := flush(); errFlush != nil {
				return result, errFlush
			}
			return result, nil
		default:
			return result, fmt.Errorf("usage: unsupported stream record kind %q", envelope.Kind)
		}
	}
}

func mergePersistedSnapshotRecords(ctx context.Context, stats *RequestStatistics, snapshot StatisticsSnapshot, cutoff time.Time) (MergeResult, error) {
	snapshot.restoreLegacyTotals()
	if err := snapshot.Archive.validate(); err != nil {
		return MergeResult{}, err
	}
	stats.mergeArchiveLocked(snapshot.Archive, time.Now().UTC())
	result := MergeResult{}
	batch := make([]persistedUsageRecord, 0, statisticsStreamBatchSize)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		added, errInsert := insertPersistedUsageBatch(ctx, stats, batch)
		result.Added += added
		batch = batch[:0]
		return errInsert
	}
	for apiName, apiSnapshot := range snapshot.APIs {
		for modelName, modelSnapshot := range apiSnapshot.Models {
			for _, detail := range modelSnapshot.Details {
				if !cutoff.IsZero() && !detail.Timestamp.IsZero() && detail.Timestamp.Before(cutoff) {
					stats.retirePersistedRecord(apiName, modelName, detail, time.Now().UTC())
					result.Skipped++
					continue
				}
				batch = append(batch, persistedUsageRecord{API: apiName, Model: modelName, Detail: detail})
				if len(batch) >= statisticsStreamBatchSize {
					if errFlush := flush(); errFlush != nil {
						return result, errFlush
					}
				}
			}
		}
	}
	if errFlush := flush(); errFlush != nil {
		return result, errFlush
	}
	return result, nil
}

func insertPersistedUsageBatch(ctx context.Context, stats *RequestStatistics, records []persistedUsageRecord) (int64, error) {
	if len(records) == 0 {
		return 0, nil
	}
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	default:
	}
	now := time.Now().UTC()
	stats.mu.Lock()
	defer stats.mu.Unlock()
	var added int64
	for index := range records {
		if index%128 == 0 {
			select {
			case <-ctx.Done():
				return added, ctx.Err()
			default:
			}
		}
		record := records[index]
		apiName := strings.TrimSpace(record.API)
		if apiName == "" {
			apiName = "unknown"
		}
		modelName := strings.TrimSpace(record.Model)
		if modelName == "" {
			modelName = "unknown"
		}
		detail := record.Detail
		detail.Tokens = normaliseTokenStats(detail.Tokens)
		if detail.LatencyMs < 0 {
			detail.LatencyMs = 0
		}
		if detail.Timestamp.IsZero() {
			detail.Timestamp = now
		}
		stats.recordImportedLocked(apiName, modelName, detail, now)
		added++
	}
	stats.retainDetailsLocked(now)
	return added, nil
}

func (reader *contextReader) Read(buffer []byte) (int, error) {
	select {
	case <-reader.ctx.Done():
		return 0, reader.ctx.Err()
	default:
		return reader.reader.Read(buffer)
	}
}

// RestoreRequestStatistics merges the persisted snapshot at path into stats.
func RestoreRequestStatistics(path string, stats *RequestStatistics) (loaded bool, result MergeResult, err error) {
	if stats == nil {
		return false, result, nil
	}
	statisticsPersistenceMu.Lock()
	defer statisticsPersistenceMu.Unlock()

	snapshot, errLoad := LoadSnapshotFile(path)
	if errLoad != nil {
		if os.IsNotExist(errLoad) {
			if legacyPath := legacyStatisticsFilePath(path); legacyPath != "" {
				snapshot, errLoad = LoadSnapshotFile(legacyPath)
			}
			if os.IsNotExist(errLoad) {
				return false, result, nil
			}
		}
		if errLoad != nil {
			return false, result, errLoad
		}
	}
	result, err = stats.mergeSnapshot(snapshot, true, false)
	return err == nil, result, err
}

// PrepareRequestStatistics builds persisted indexes in an isolated store so
// the live collector remains responsive. A pending shutdown sidecar is merged
// as unpersisted data and is retained until the combined main snapshot is
// durably written.
func PrepareRequestStatistics(ctx context.Context, path string) (loaded bool, prepared *RequestStatistics, result MergeResult, err error) {
	loaded, preparation, result, err := PrepareRequestStatisticsWithPolicy(ctx, path, PersistencePolicy{})
	return loaded, preparation.Statistics, result, err
}

// PrepareRequestStatisticsWithPolicy restores automatic snapshots directly
// into an isolated store. Stream records are decoded and inserted in fixed
// batches; legacy version 1 remains a one-time full-object compatibility path.
func PrepareRequestStatisticsWithPolicy(ctx context.Context, path string, policy PersistencePolicy) (loaded bool, preparation PreparedStatisticsRestore, result MergeResult, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	prepared := NewRequestStatistics()
	prepared.SetMemoryRetention(policy.MemoryMaxDetails, policy.MemoryRetentionDays)
	preparation.Statistics = prepared
	cutoff := time.Time{}
	if policy.DetailRetentionDays > 0 {
		cutoff = time.Now().UTC().AddDate(0, 0, -policy.DetailRetentionDays)
	}
	version, mainResult, errLoad := loadStatisticsFileInto(ctx, path, prepared, cutoff, true)
	if errLoad != nil {
		if os.IsNotExist(errLoad) {
			if legacyPath := legacyStatisticsFilePath(path); legacyPath != "" {
				version, mainResult, errLoad = loadStatisticsFileInto(ctx, legacyPath, prepared, cutoff, true)
				loaded = errLoad == nil
				if loaded {
					preparation.MigrationSource = legacyPath
				}
			}
		}
		if errLoad != nil && !os.IsNotExist(errLoad) {
			return false, PreparedStatisticsRestore{}, result, errLoad
		}
	} else {
		loaded = true
	}
	if errLoad == nil {
		result = mainResult
		preparation.NeedsMigration = version < previousStreamVersion || result.Skipped > 0
	}

	pendingPath := PendingStatisticsFilePath(path)
	if pendingPath == "" {
		return loaded, preparation, result, nil
	}
	pending, digest, errDigest := openPendingFile(ctx, pendingPath)
	if errDigest != nil {
		if os.IsNotExist(errDigest) {
			return loaded, preparation, result, nil
		}
		return false, PreparedStatisticsRestore{}, result, errDigest
	}
	defer func() { _ = pending.Close() }()
	if prepared.history.consumedPending == digest {
		return loaded, preparation, result, nil
	}
	pendingVersion, pendingResult, errPending := decodeStatisticsFile(ctx, pending, prepared, cutoff, false, nil)
	if errPending != nil {
		return false, PreparedStatisticsRestore{}, result, errPending
	}
	prepared.history.consumedPending = digest
	result.Added += pendingResult.Added
	result.Skipped += pendingResult.Skipped
	if pendingVersion < previousStreamVersion {
		preparation.NeedsMigration = true
	}
	return true, preparation, result, nil
}
