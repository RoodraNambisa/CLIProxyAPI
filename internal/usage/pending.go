package usage

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"
	"weak"
)

// The persistence mutex guards this registry. Weak references identify a live
// writer across Clear without retaining its store or confusing reused addresses.
// Contributions from earlier processes and released writers become one base.
var pendingWriters = make(map[string]weak.Pointer[RequestStatistics])

func pendingWriterID(s *RequestStatistics) string {
	current := weak.Make(s)
	var source string
	for id, writer := range pendingWriters {
		if writer == current {
			source = id
		} else if writer.Value() == nil {
			delete(pendingWriters, id)
		}
	}
	if source == "" {
		source = rand.Text()
		pendingWriters[source] = current
	}
	return source
}

type pendingSection struct {
	header      statisticsStreamEnvelope
	start, size int64
}

type pendingIndex struct {
	sections []pendingSection
}

// Source headers are allowed only in a sidecar. A continuation must be
// explicitly announced by the previous header and end in its own footer.
func decodePendingStreams(ctx context.Context, decoder *json.Decoder, stats *RequestStatistics, cutoff time.Time, header statisticsStreamEnvelope, index *pendingIndex) (MergeResult, error) {
	var result MergeResult
	owners := make(map[string]struct{})
	for {
		owner := header.PendingSource
		if header.Kind != "header" || header.Version != StatisticsFileVersion || owner == "" {
			return result, fmt.Errorf("usage: invalid pending stream header")
		}
		if _, duplicate := owners[owner]; duplicate {
			return result, fmt.Errorf("usage: repeated pending source")
		}
		owners[owner] = struct{}{}
		start := decoder.InputOffset()
		target := stats
		if index != nil {
			// Live contributions are either replaced or copied by byte range.
			// Only the inactive writers need to be materialized and compacted.
			if _, active := pendingWriters[owner]; active {
				target = nil
			}
		}
		part, err := decodeStatisticsSection(ctx, decoder, target, cutoff, header.Version)
		if err != nil {
			return result, err
		}
		result.Added += part.Added
		result.Skipped += part.Skipped
		if target == nil {
			index.sections = append(index.sections, pendingSection{header: header, start: start, size: decoder.InputOffset() - start})
		}
		if !header.PendingMore {
			return result, checkStatisticsStreamEnd(decoder)
		}
		header = statisticsStreamEnvelope{}
		if err = decoder.Decode(&header); err != nil {
			return result, fmt.Errorf("usage: read pending continuation: %w", err)
		}
	}
}

func savePendingStatistics(path, pendingPath string, stats *RequestStatistics, afterCapture func()) error {
	statisticsPersistenceMu.Lock()
	defer statisticsPersistenceMu.Unlock()

	source := pendingWriterID(stats)
	var consumed string
	var limit int
	var age time.Duration
	live, err := spoolRequestStatisticsWithCapture(pendingPath, stats, func() {
		stats.mu.RLock()
		consumed = stats.history.consumedPending
		limit, age = stats.memory.limit, stats.memory.age
		stats.mu.RUnlock()
		if afterCapture != nil {
			afterCapture()
		}
	})
	if err != nil {
		return err
	}
	defer live.closeAndRemove()
	trim, err := live.pendingStream(source, false)
	if err != nil {
		return err
	}

	var index pendingIndex
	var base *statisticsRecordSpool
	var baseTrim statisticsStreamTrim
	ctx := context.Background()
	previous, digest, err := openPendingFile(ctx, pendingPath)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if previous != nil {
		defer func() { _ = previous.Close() }()
	}
	if previous != nil && digest != consumed && digest != consumedPendingDigest(path) {
		prior := NewRequestStatistics()
		prior.memory.limit, prior.memory.age = limit, age
		if _, _, err = decodeStatisticsFile(ctx, previous, prior, time.Time{}, false, &index); err != nil {
			return err
		}
		if prior.history.version != 0 {
			base, err = spoolRequestStatistics(pendingPath, prior)
			if err != nil {
				return err
			}
			defer base.closeAndRemove()
			baseTrim, err = base.pendingStream("base", true)
			if err != nil {
				return err
			}
		}
	}

	return installStatisticsFile(pendingPath, func(dst *os.File) error {
		if base != nil {
			if errWrite := base.writeStream(dst, baseTrim); errWrite != nil {
				return errWrite
			}
		}
		for _, part := range index.sections {
			if part.header.PendingSource == source {
				continue
			}
			part.header.PendingMore = true
			// InputOffset spans whitespace following the old header up to
			// the last byte of the footer. Leave a newline before the next header.
			data, errEncode := json.Marshal(part.header)
			if errEncode != nil {
				return errEncode
			}
			if _, errWrite := dst.Write(data); errWrite != nil {
				return errWrite
			}
			if _, errCopy := io.CopyN(dst, io.NewSectionReader(previous, part.start, part.size), part.size); errCopy != nil {
				return errCopy
			}
			if _, errWrite := dst.WriteString("\n"); errWrite != nil {
				return errWrite
			}
		}
		return live.writeStream(dst, trim)
	})
}

func (spool *statisticsRecordSpool) pendingStream(source string, more bool) (statisticsStreamTrim, error) {
	header, err := marshalStatisticsStreamLine(statisticsStreamEnvelope{
		Kind:          "header",
		Version:       StatisticsFileVersion,
		ExportedAt:    time.Now().UTC(),
		PendingSource: source,
		PendingMore:   more,
	})
	if err != nil {
		return statisticsStreamTrim{}, err
	}
	spool.header = header
	return calculateStatisticsStreamTrim(spool, 0)
}
