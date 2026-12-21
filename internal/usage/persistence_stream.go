package usage

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type statisticsRecordSpool struct {
	archive          *UsageArchiveSnapshot
	pruned           int
	archiveBytes     int64
	file             *os.File
	path             string
	header           []byte
	recordBytes      int64
	records          int
	version          uint64
	persistedVersion uint64
}

type statisticsPersistenceCursor struct {
	timestamp time.Time
	id        uint64
	valid     bool
}

func (spool *statisticsRecordSpool) closeAndRemove() {
	if spool == nil {
		return
	}
	if spool.file != nil {
		_ = spool.file.Close()
	}
	if spool.path != "" {
		_ = os.Remove(spool.path)
	}
}

type statisticsStreamTrim struct {
	offset        int64
	remaining     int64
	removeRecords int
	keepRecords   int
	footer        []byte
	finalBytes    int64
}

func spoolRequestStatistics(path string, stats *RequestStatistics) (*statisticsRecordSpool, error) {
	return spoolRequestStatisticsWithCapture(path, stats, nil)
}

func spoolRequestStatisticsWithCapture(path string, stats *RequestStatistics, afterCapture func()) (*statisticsRecordSpool, error) {
	return spoolRequestStatisticsWindow(path, stats, afterCapture, time.Time{})
}

func spoolRequestStatisticsWindow(path string, stats *RequestStatistics, afterCapture func(), cutoff time.Time) (*statisticsRecordSpool, error) {
	target := strings.TrimSpace(path)
	if target == "" {
		return nil, fmt.Errorf("usage: empty snapshot path")
	}
	target = filepath.Clean(target)
	dir := filepath.Dir(target)
	if errMkdir := os.MkdirAll(dir, 0o755); errMkdir != nil {
		return nil, fmt.Errorf("usage: create snapshot directory: %w", errMkdir)
	}
	raw, errCreate := os.CreateTemp(dir, "usage-records-*.tmp")
	if errCreate != nil {
		return nil, fmt.Errorf("usage: create record spool: %w", errCreate)
	}
	spool := &statisticsRecordSpool{file: raw, path: raw.Name()}
	fail := func(err error) (*statisticsRecordSpool, error) {
		spool.closeAndRemove()
		return nil, err
	}

	epoch, err := beginStatisticsCapture(stats)
	if err != nil {
		return fail(err)
	}
	defer epoch.end()
	header, errHeader := marshalStatisticsStreamLine(statisticsStreamEnvelope{
		ConsumedPending: epoch.consumedPending,
		Kind:            "header",
		Version:         StatisticsFileVersion,
		ExportedAt:      time.Now().UTC(),
	})
	if errHeader != nil {
		return fail(errHeader)
	}
	spool.header = header
	spool.version, spool.persistedVersion = epoch.version, epoch.persistedVersion
	spool.archive = epoch.archive
	if afterCapture != nil {
		afterCapture()
	}

	encoder := json.NewEncoder(raw)
	var expired *usageArchive
	now := time.Now().UTC()
	err = epoch.batches(context.Background(), func(records []persistedUsageRecord) error {
		for index := range records {
			detail := records[index].Detail
			if !cutoff.IsZero() && detail.Timestamp.Before(cutoff) {
				if expired == nil {
					expired = newUsageArchive()
				}
				expired.add(records[index].API, records[index].Model, detail, now)
				spool.pruned++
				continue
			}
			if errEncode := encoder.Encode(statisticsStreamEnvelope{
				Kind:   "request",
				API:    records[index].API,
				Model:  records[index].Model,
				Detail: &detail,
			}); errEncode != nil {
				return fmt.Errorf("usage: encode stream request record: %w", errEncode)
			}
			spool.records++
		}
		return nil
	})
	if err != nil {
		return fail(err)
	}
	position, errPosition := raw.Seek(0, io.SeekCurrent)
	if errPosition != nil {
		return fail(fmt.Errorf("usage: inspect record spool: %w", errPosition))
	}
	spool.recordBytes = position
	if epoch.retired != nil || expired != nil {
		if expired == nil {
			expired = newUsageArchive()
		}
		expired.mergeSnapshot(spool.archive, now)
		expired.mergeSnapshot(epoch.retired.snapshot(), now)
		spool.archive = expired.snapshot()
	}
	return spool, nil
}

func persistenceRecordBatchAfter(stats *RequestStatistics, cursor statisticsPersistenceCursor, highWaterID uint64, batchSize int) ([]persistedUsageRecord, statisticsPersistenceCursor, bool) {
	if stats == nil || batchSize <= 0 {
		return nil, cursor, true
	}
	stats.mu.Lock()
	defer stats.mu.Unlock()
	stats.window.index.sortLocked()
	start := 0
	if cursor.valid {
		start = sort.Search(len(stats.window.index.byTime), func(index int) bool {
			ref := stats.window.index.byTime[index]
			if !ref.Timestamp.Equal(cursor.timestamp) {
				return ref.Timestamp.After(cursor.timestamp)
			}
			return ref.ID > cursor.id
		})
	}
	records := make([]persistedUsageRecord, 0, batchSize)
	nextCursor := cursor
	index := start
	for ; index < len(stats.window.index.byTime); index++ {
		ref := stats.window.index.byTime[index]
		nextCursor = statisticsPersistenceCursor{timestamp: ref.Timestamp, id: ref.ID, valid: true}
		if ref.ID > highWaterID {
			continue
		}
		location, ok := stats.window.index.locations[ref.ID]
		if !ok {
			continue
		}
		apiValue := stats.window.apis[location.API]
		if apiValue == nil {
			continue
		}
		modelValue := apiValue.Models[location.Model]
		if modelValue == nil || location.Offset >= uint32(len(modelValue.Details)) {
			continue
		}
		detail := modelValue.Details[location.Offset]
		if detail.internalID != ref.ID {
			continue
		}
		records = append(records, persistedUsageRecord{
			API:    location.API,
			Model:  location.Model,
			Detail: publicRequestDetail(detail),
		})
		if len(records) >= batchSize {
			index++
			break
		}
	}
	if stats.spooling != nil && stats.spooling.high == highWaterID {
		stats.spooling.cursor = nextCursor
	}
	return records, nextCursor, index >= len(stats.window.index.byTime)
}

func installStatisticsStream(path string, spool *statisticsRecordSpool, trim statisticsStreamTrim) error {
	return installStatisticsFile(path, func(dst *os.File) error {
		return spool.writeStream(dst, trim)
	})
}

func installStatisticsFile(path string, write func(*os.File) error) error {
	return installStatisticsFileChecked(path, write, nil)
}

func installStatisticsFileChecked(path string, write func(*os.File) error, beforeRename func() error) error {
	target := filepath.Clean(strings.TrimSpace(path))
	dir := filepath.Dir(target)
	temporary, errCreate := os.CreateTemp(dir, "usage-statistics-*.tmp")
	if errCreate != nil {
		return fmt.Errorf("usage: create temp snapshot file: %w", errCreate)
	}
	temporaryPath := temporary.Name()
	committed := false
	defer func() {
		_ = temporary.Close()
		if !committed {
			_ = os.Remove(temporaryPath)
		}
	}()
	if err := write(temporary); err != nil {
		return err
	}
	if errSync := temporary.Sync(); errSync != nil {
		return fmt.Errorf("usage: sync temp snapshot file: %w", errSync)
	}
	if errClose := temporary.Close(); errClose != nil {
		return fmt.Errorf("usage: close temp snapshot file: %w", errClose)
	}
	if beforeRename != nil {
		if err := beforeRename(); err != nil {
			return err
		}
	}
	if errRename := os.Rename(temporaryPath, target); errRename != nil {
		return fmt.Errorf("usage: rename snapshot file: %w", errRename)
	}
	committed = true
	if dirHandle, errOpenDir := os.Open(dir); errOpenDir == nil {
		_ = dirHandle.Sync()
		_ = dirHandle.Close()
	}
	return nil
}

func (spool *statisticsRecordSpool) writeStream(temporary *os.File, trim statisticsStreamTrim) error {
	if _, errWrite := temporary.Write(spool.header); errWrite != nil {
		return fmt.Errorf("usage: write stream header: %w", errWrite)
	}
	if _, errSeek := spool.file.Seek(trim.offset, io.SeekStart); errSeek != nil {
		return fmt.Errorf("usage: seek retained record window: %w", errSeek)
	}
	if _, errCopy := io.CopyN(temporary, spool.file, trim.remaining+spool.archiveBytes); errCopy != nil {
		return fmt.Errorf("usage: copy retained record window: %w", errCopy)
	}
	if _, errWrite := temporary.Write(trim.footer); errWrite != nil {
		return fmt.Errorf("usage: write stream footer: %w", errWrite)
	}
	return nil
}

func marshalStatisticsStreamLine(envelope statisticsStreamEnvelope) ([]byte, error) {
	data, errMarshal := json.Marshal(envelope)
	if errMarshal != nil {
		return nil, fmt.Errorf("usage: marshal stream snapshot record: %w", errMarshal)
	}
	return append(data, '\n'), nil
}
