package usage

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"
)

// Restore works on a private, unpublished store. Rows which have already aged
// out of the disk window still contribute to the lifetime billing totals.
func (s *RequestStatistics) retirePersistedRecord(api, model string, d RequestDetail, now time.Time) {
	if s.archive == nil {
		s.archive = newUsageArchive()
	}
	d.Tokens = normaliseTokenStats(d.Tokens)
	s.archive.add(normalizeUsageDimension(api), normalizeUsageDimension(model), d, now)
	s.restoreArchiveBoundsLocked()
	s.markChangedLocked()
}

func (s *RequestStatistics) mergePersistedArchive(r *archiveRow, now time.Time) {
	if s.archive == nil {
		s.archive = newUsageArchive()
	}
	s.archive.addValue(r.archiveSeries, &r.archiveValue, archiveHour(r.First), !r.Historical, now)
	s.restoreArchiveBoundsLocked()
	s.markChangedLocked()
}

// The spool starts with time-ordered details. Aggregate records follow them,
// so trimming the prefix needs no extra copy of the surviving detail window.
func (spool *statisticsRecordSpool) writeArchive(trim *statisticsStreamTrim) error {
	if _, err := spool.file.Seek(spool.recordBytes, io.SeekStart); err != nil {
		return err
	}
	spool.archiveBytes = 0
	var n int64
	overflow := false
	if snap := spool.archive; snap != nil {
		writer := bufio.NewWriterSize(spool.file, 64*1024)
		enc := json.NewEncoder(writer)
		for i := range snap.Rows {
			if err := enc.Encode(statisticsStreamEnvelope{Kind: "archive", Rollup: &snap.Rows[i]}); err != nil {
				return fmt.Errorf("usage: encode archive: %w", err)
			}
			n++
		}
		if err := writer.Flush(); err != nil {
			return err
		}
		end, err := spool.file.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		spool.archiveBytes = end - spool.recordBytes
		overflow = snap.Overflow
	}
	footer, err := marshalStatisticsStreamLine(statisticsStreamEnvelope{Kind: "footer", Records: int64(trim.keepRecords), Rollups: n, Overflow: overflow})
	if err != nil {
		return err
	}
	trim.footer = footer
	trim.finalBytes = int64(len(spool.header)) + trim.remaining + spool.archiveBytes + int64(len(footer))
	return nil
}

// The disk budget is independent of live retention. Fold only the disk copy
// of discarded rows into its own ledger. On failure the previous file stays
// intact and the live store is still dirty.
func calculateStatisticsStreamTrim(spool *statisticsRecordSpool, maxBytes int64) (statisticsStreamTrim, error) {
	trim := statisticsStreamTrim{remaining: spool.recordBytes, keepRecords: spool.records}
	var folded *usageArchive
	now := time.Now().UTC()
	for {
		if err := spool.writeArchive(&trim); err != nil {
			return trim, err
		}
		if maxBytes <= 0 || trim.finalBytes <= maxBytes {
			return trim, nil
		}
		if folded == nil {
			folded = newUsageArchive()
			folded.mergeSnapshot(spool.archive, now)
		}
		if trim.keepRecords == 0 || trim.finalBytes-trim.remaining > maxBytes {
			if len(folded.oldest) > 0 {
				for len(folded.oldest) > 0 {
					folded.compactHour()
				}
				spool.archive = folded.snapshot()
				continue
			}
			return trim, fmt.Errorf("usage: cumulative statistics exceed snapshot size limit of %d bytes", maxBytes)
		}
		if _, err := spool.file.Seek(trim.offset, io.SeekStart); err != nil {
			return trim, err
		}
		r := bufio.NewReaderSize(spool.file, 64*1024)
		over := trim.finalBytes - maxBytes
		for trim.keepRecords > 0 && over > 0 {
			line, err := r.ReadBytes('\n')
			if err != nil {
				return trim, fmt.Errorf("usage: scan record spool: %w", err)
			}
			var record statisticsStreamEnvelope
			if err = json.Unmarshal(line, &record); err != nil || record.Detail == nil {
				return trim, fmt.Errorf("usage: invalid record in snapshot spool")
			}
			folded.add(record.API, record.Model, *record.Detail, now)
			size := int64(len(line))
			over -= size
			trim.offset += size
			trim.remaining -= size
			trim.removeRecords++
			trim.keepRecords--
		}
		spool.archive = folded.snapshot()
	}
}

// Hash and decode the same open file, even if a concurrent atomic rename
// replaces the path. The main header records this digest before unlinking.
func openPendingFile(ctx context.Context, path string) (*os.File, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", err
	}
	h := sha256.New()
	if _, err = io.Copy(h, &contextReader{ctx: ctx, reader: f}); err == nil {
		_, err = f.Seek(0, io.SeekStart)
	}
	if err != nil {
		_ = f.Close()
		return nil, "", err
	}
	return f, fmt.Sprintf("%x", h.Sum(nil)), nil
}

func consumedPendingDigest(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()
	var header statisticsStreamEnvelope
	if err = json.NewDecoder(io.LimitReader(f, 4096)).Decode(&header); err != nil || header.Kind != "header" {
		return ""
	}
	return header.ConsumedPending
}

// Install the high-water mark, the initial ledger and the eviction listener
// under the same lock. No detail copies are needed between batches.
type statisticsCapture struct {
	*archiveCapture
	source                    *RequestStatistics
	archive                   *UsageArchiveSnapshot
	version, persistedVersion uint64
	consumedPending           string
}

func beginStatisticsCapture(s *RequestStatistics) (*statisticsCapture, error) {
	s.flushPending()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.spooling != nil {
		return nil, fmt.Errorf("usage: snapshot already in progress")
	}
	s.sortDetailIndexLocked()
	s.spooling = &archiveCapture{high: s.nextDetailID}
	s.disk.capturing = true
	return &statisticsCapture{
		archiveCapture:   s.spooling,
		source:           s,
		archive:          s.archive.snapshot(),
		version:          s.changeCount,
		persistedVersion: s.persistedCount,
		consumedPending:  s.consumedPending,
	}, nil
}

// Clear and restore can reuse detail IDs. Both reset the disk state, so
// reject any partially copied window that crossed one of these operations.
func (c *statisticsCapture) end() bool {
	s := c.source
	if s == nil {
		return false
	}
	c.source = nil
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.spooling != c.archiveCapture {
		return false
	}
	s.spooling = nil
	valid := s.disk.capturing
	s.disk.capturing = false
	return valid
}

func (c *statisticsCapture) batches(ctx context.Context, visit func([]persistedUsageRecord) error) error {
	var cursor statisticsPersistenceCursor
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		records, next, done := persistenceRecordBatchAfter(c.source, cursor, c.high, statisticsStreamBatchSize)
		if err := visit(records); err != nil {
			return err
		}
		if done {
			if !c.end() {
				return fmt.Errorf("usage: history replaced during snapshot")
			}
			return ctx.Err()
		}
		cursor = next
	}
}

func copyRequestStatisticsRecords(ctx context.Context, source, target *RequestStatistics) error {
	if source == nil || target == nil {
		return nil
	}
	epoch, err := beginStatisticsCapture(source)
	if err != nil {
		return err
	}
	defer epoch.end()
	if err = epoch.batches(ctx, func(rows []persistedUsageRecord) error {
		_, errInsert := insertPersistedUsageBatch(ctx, target, rows)
		return errInsert
	}); err != nil {
		return err
	}
	target.mu.Lock()
	defer target.mu.Unlock()
	now := time.Now().UTC()
	target.mergeArchiveLocked(epoch.archive, now)
	target.mergeArchiveLocked(epoch.retired.snapshot(), now)
	return nil
}
