package usage

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

type MergeResult struct {
	Added   int64 `json:"added"`
	Skipped int64 `json:"skipped"`
}

// MergeSnapshot merges an exported statistics snapshot into the current store.
// Existing data is preserved and duplicate request details are skipped.
func (s *RequestStatistics) MergeSnapshot(snapshot StatisticsSnapshot) MergeResult {
	result, _ := s.ImportSnapshot(snapshot)
	return result
}

func (s *RequestStatistics) mergePersistedSnapshot(snapshot StatisticsSnapshot) MergeResult {
	result, _ := s.mergeSnapshot(snapshot, true, false)
	return result
}

func (s *RequestStatistics) mergeSnapshotContext(ctx context.Context, snapshot StatisticsSnapshot, markPersistedIfClean, deduplicate bool) (MergeResult, error) {
	if s == nil {
		return MergeResult{}, nil
	}
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	cleanBeforeMerge := s.changeCount == s.persistedCount
	result, errMerge := s.mergeSnapshotLocked(ctx, snapshot, deduplicate)
	if errMerge == nil && markPersistedIfClean && cleanBeforeMerge {
		s.persistedCount = s.changeCount
	}
	return result, errMerge
}

func (s *RequestStatistics) mergeSnapshot(snapshot StatisticsSnapshot, markPersistedIfClean, advanceHistory bool) (MergeResult, error) {
	result := MergeResult{}
	if s == nil {
		return result, nil
	}
	s.flushPending()

	s.mu.Lock()
	defer s.mu.Unlock()
	cleanBeforeMerge := s.changeCount == s.persistedCount
	result, err := s.mergeSnapshotLocked(context.Background(), snapshot, true)
	if err != nil {
		return result, err
	}
	if advanceHistory && result.Added > 0 {
		s.historyGeneration++
	}
	if markPersistedIfClean && cleanBeforeMerge {
		s.persistedCount = s.changeCount
	}
	return result, nil
}

func (s *RequestStatistics) mergeSnapshotLocked(ctx context.Context, snapshot StatisticsSnapshot, deduplicate bool) (MergeResult, error) {
	result := MergeResult{}
	select {
	case <-ctx.Done():
		return result, ctx.Err()
	default:
	}
	now := time.Now().UTC()
	snapshot.restoreLegacyTotals()
	if err := snapshot.Archive.validate(); err != nil {
		return result, err
	}
	snap := snapshot.Archive
	var seen map[[sha256.Size]byte]struct{}
	if deduplicate {
		var err error
		snap, result, err = s.planArchiveImportLocked(snapshot, now)
		if err != nil {
			return MergeResult{}, err
		}
		seen = make(map[[sha256.Size]byte]struct{}, len(s.detailLocations))
		for apiName, stats := range s.apis {
			if stats == nil {
				continue
			}
			for modelName, modelStatsValue := range stats.Models {
				if modelStatsValue == nil {
					continue
				}
				for _, detail := range modelStatsValue.Details {
					seen[dedupKey(apiName, modelName, detail)] = struct{}{}
				}
			}
		}
		if s.archive.overlapsNewDetails(snapshot, seen) {
			return MergeResult{}, ErrUsageArchiveOverlap
		}
	}
	s.mergeArchiveLocked(snap, now)
	processed := 0
	for apiName, apiSnapshot := range snapshot.APIs {
		apiName = strings.TrimSpace(apiName)
		if apiName == "" {
			continue
		}
		for modelName, modelSnapshot := range apiSnapshot.Models {
			modelName = strings.TrimSpace(modelName)
			if modelName == "" {
				modelName = "unknown"
			}
			for _, detail := range modelSnapshot.Details {
				processed++
				if processed%1024 == 0 {
					select {
					case <-ctx.Done():
						return result, ctx.Err()
					default:
					}
				}
				detail.Tokens = normaliseTokenStats(detail.Tokens)
				if detail.LatencyMs < 0 {
					detail.LatencyMs = 0
				}
				if detail.Timestamp.IsZero() {
					detail.Timestamp = time.Now()
				}
				if deduplicate {
					key := dedupKey(apiName, modelName, detail)
					if _, exists := seen[key]; exists {
						result.Skipped++
						continue
					}
					seen[key] = struct{}{}
				}
				s.recordImportedLocked(apiName, modelName, detail, now)
				result.Added++
				if result.Added%statisticsStreamBatchSize == 0 {
					s.retainDetailsLocked(now)
				}
			}
		}
	}
	if result.Added > 0 {
		s.sortDetailIndexLocked()
		s.pruneTimeBucketsLocked(now)
		s.retainDetailsLocked(now)
	}
	select {
	case <-ctx.Done():
		return result, ctx.Err()
	default:
	}
	return result, nil
}

// ApplyPreparedRestore atomically installs a fully built persisted store and
// replays the small live window collected while it was loading. A destructive
// mutation after expectedHistoryGeneration makes the restore stale.
func (s *RequestStatistics) ApplyPreparedRestore(prepared *RequestStatistics, expectedHistoryGeneration uint64) (MergeResult, bool) {
	if s == nil || prepared == nil || s == prepared {
		return MergeResult{}, false
	}
	s.flushPending()
	prepared.flushPending()

	prepared.mu.Lock()
	defer prepared.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.historyGeneration != expectedHistoryGeneration {
		return MergeResult{}, false
	}

	if len(s.restoreRemovals) > 0 {
		if prepared.removeAuthIndexesLocked(s.restoreRemovals) > 0 {
			prepared.markChangedLocked()
		}
	}
	// Preserve (timestamp, insertion ID) order independently of per-model
	// slice swaps. Borrow the detached live store instead of copying its payloads.
	s.sortDetailIndexLocked()
	live := RequestStatistics{apis: s.apis, detailLocations: s.detailLocations, detailIndex: s.detailIndex, archive: s.archive}
	liveChangeCount := s.changeCount
	historyGeneration := s.historyGeneration
	s.adoptPreparedLocked(prepared)
	if s.changeCount < liveChangeCount {
		s.changeCount = liveChangeCount
	}
	if s.persistedCount > s.changeCount {
		s.persistedCount = s.changeCount
	}
	s.historyGeneration = historyGeneration
	now := time.Now().UTC()
	s.mergeArchiveLocked(live.archive.snapshot(), now)
	result := MergeResult{}
	for _, ref := range live.detailIndex {
		d, loc := live.lookupDetailLocked(ref.ID)
		if d == nil {
			continue
		}
		s.recordImportedLocked(loc.API, loc.Model, *d, now)
		result.Added++
		if result.Added%statisticsStreamBatchSize == 0 {
			s.retainDetailsLocked(now)
		}
	}
	s.retainDetailsLocked(now)
	s.pruneTimeBucketsLocked(now)
	return result, true
}

func (s *RequestStatistics) adoptPreparedLocked(prepared *RequestStatistics) {
	s.queryGeneration++
	s.totalRequests = prepared.totalRequests
	s.successCount = prepared.successCount
	s.failureCount = prepared.failureCount
	s.totalTokens = prepared.totalTokens
	s.tokens = prepared.tokens
	s.changeCount = prepared.changeCount
	s.persistedCount = prepared.persistedCount
	s.apis = prepared.apis
	s.auths = prepared.auths
	s.models = prepared.models
	s.sources = prepared.sources
	s.oldestAt = prepared.oldestAt
	s.newestAt = prepared.newestAt
	s.dayOnlyFutureOldest = prepared.dayOnlyFutureOldest
	s.dayOnlyFutureNewest = prepared.dayOnlyFutureNewest
	s.requestsByDay = prepared.requestsByDay
	s.requestsByHour = prepared.requestsByHour
	s.tokensByDay = prepared.tokensByDay
	s.tokensByHour = prepared.tokensByHour
	s.tokenRowsByDay = prepared.tokenRowsByDay
	s.tokenRowsByHour = prepared.tokenRowsByHour
	s.minuteBuckets = prepared.minuteBuckets
	s.hourBuckets = prepared.hourBuckets
	s.dayBuckets = prepared.dayBuckets
	s.detailIndex = prepared.detailIndex
	s.detailIndexDirty = prepared.detailIndexDirty
	s.detailIndexSorted = prepared.detailIndexSorted
	s.imageAttempts = prepared.imageAttempts
	s.imageAttemptsSorted = prepared.imageAttemptsSorted
	s.detailLocations = prepared.detailLocations
	s.detailIndexTombstones = prepared.detailIndexTombstones
	s.removedDeliveries = prepared.removedDeliveries
	s.nextDetailID = prepared.nextDetailID
	s.authDetailIDs = prepared.authDetailIDs
	s.requestDetailIDs = prepared.requestDetailIDs
	s.stringPool = prepared.stringPool
	s.lastPrunedMinute = prepared.lastPrunedMinute
	s.legacyHourBuckets = prepared.legacyHourBuckets
	s.archive = prepared.archive
	s.consumedPending = prepared.consumedPending
	s.disk = diskWindowState{}
	s.invalidateFailuresLocked()
	s.memory.resetWindow()
	s.memory.tailMin = prepared.memory.tailMin
}

func dedupKey(apiName, modelName string, detail RequestDetail) [sha256.Size]byte {
	timestamp := detail.Timestamp.UTC().Format(time.RFC3339Nano)
	tokens := normaliseTokenStats(detail.Tokens)
	key := fmt.Sprintf(
		"%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%t|%t|%d|%d|%d|%d|%d|%d",
		apiName,
		modelName,
		timestamp,
		detail.Source,
		strings.TrimSpace(detail.ClientIP),
		detail.AuthIndex,
		strings.TrimSpace(detail.RequestServiceTier),
		strings.TrimSpace(detail.ResponseServiceTier),
		detail.RequestMethod,
		detail.RequestPath,
		detail.Failed,
		detail.Auxiliary,
		tokens.InputTokens,
		tokens.OutputTokens,
		tokens.ReasoningTokens,
		tokens.CachedTokens,
		tokens.CacheCreationTokens,
		tokens.TotalTokens,
	)
	if tier := comparableTier(detail.EffectiveServiceTier); tier != "" {
		key += "|outbound|" + tier
	} else if detail.omittedServiceTier() {
		key += "|outbound|omitted"
	} else if raw := strings.TrimSpace(detail.EffectiveServiceTier); raw != "" {
		key += fmt.Sprintf("|outbound|%q", raw)
	}
	if detail.RequestID != "" {
		key += fmt.Sprintf("|request|%q", detail.RequestID)
	}
	if detail.CorrelationIDs != (coreusage.CorrelationIDs{}) {
		key += fmt.Sprintf("|client|%q|%q|%q", detail.SessionID, detail.ParentSessionID, detail.ClientRequestID)
	}
	if detail.ImageAggregation.Role != "" {
		key += fmt.Sprintf("|%s|%s|%d|%d", detail.ImageAggregation.Role, detail.ImageAggregation.BatchID, detail.ImageAggregation.ImageIndex, detail.ImageAggregation.AttemptIndex)
	}
	if m := detail.Media; m != nil && (m.Seconds > 0 || m.ActiveSeconds > 0 || m.StandbySeconds > 0 || m.VideoSeconds > 0) {
		key += fmt.Sprintf("|time|%g|%g|%g|%g|%t", m.Seconds, m.ActiveSeconds, m.StandbySeconds, m.VideoSeconds, m.Project)
	}
	return sha256.Sum256([]byte(key))
}
