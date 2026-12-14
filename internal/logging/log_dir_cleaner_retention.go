package logging

import (
	"container/heap"
	"context"
	"math"
	"os"
	"slices"
	"time"
)

// Keep only the oldest candidates for the next pass. Directory order is
// unspecified. Never remove entries while a directory stream is still open.
const logRetentionBatch = 32 * 1024

type oldestLogs []LogFile

func (h oldestLogs) Len() int           { return len(h) }
func (h oldestLogs) Less(i, j int) bool { return pruneOrder(h[i], h[j]) > 0 }
func (h oldestLogs) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *oldestLogs) Push(x any)        { *h = append(*h, x.(LogFile)) }
func (h *oldestLogs) Pop() any {
	last := (*h)[len(*h)-1]
	*h = slices.Delete(*h, len(*h)-1, len(*h))
	return last
}

func (h *oldestLogs) collect(f LogFile, limit int, kept *LogDirectorySnapshot) {
	if len(*h) < limit {
		*h = append(*h, f)
		if len(*h) == limit {
			heap.Init(h)
		}
		return
	}
	if pruneOrder(f, (*h)[0]) < 0 {
		f, (*h)[0] = (*h)[0], f
		heap.Fix(h, 0)
	}
	kept.add(f)
}

// Apply request retention before computing the directory-wide budget. Each
// pass counts the entire scope, including the active log, but only sorts and
// revalidates one batch. A failed removal is never retried in the same pass.
func enforceLogRetention(ctx context.Context, root *os.Root, protected string, policies []LogPrunePolicy, now time.Time, batchSize int) (LogPruneResult, error) {
	var result LogPruneResult
	var files oldestLogs
	scope := policies[len(policies)-1]
	for _, policy := range policies {
		cutoff := policy.cutoff(now)
		var through LogFile
		remaining := math.MaxInt
		for remaining > 0 {
			limit := min(remaining, batchSize)
			files = files[:0]
			var budget LogGroup
			initial := !result.before.Available
			after := LogDirectorySnapshot{Available: true}
			err := walkLogDirectory(ctx, root, func(f LogFile) error {
				if !scope.owns(root, f) {
					return nil
				}
				if initial {
					result.before.add(f)
					if f.Name == protected {
						result.ProtectedFiles++
					}
				}
				// Do not retry a failed prefix or charge it against newer
				// files. A protected log still counts in every pass.
				attempted := through.Name != "" && pruneOrder(f, through) <= 0
				if !policy.includes(f) || attempted && f.Name != protected {
					after.add(f)
					return nil
				}
				budget.Count++
				budget.Bytes += f.Size
				if f.Name == protected {
					after.add(f)
				} else {
					files.collect(f, limit, &after)
				}
				return nil
			})
			if err != nil {
				return result, err
			}
			result.before.Available = true
			// Bound work even if new files arrive faster than we can unlink.
			remaining = min(remaining, budget.Count)
			slices.SortFunc(files, pruneOrder)
			// All policies remove an oldest-first prefix. Both the remaining
			// budget pressure and the age of each candidate only decrease.
			matched := 0
			for _, f := range files {
				if !policy.matches(f, cutoff, budget.Count, budget.Bytes) {
					break
				}
				budget.Count--
				budget.Bytes -= f.Size
				result.MatchedFiles++
				result.MatchedBytes += f.Size
				matched++
			}
			for _, f := range files[matched:] {
				after.add(f)
			}
			if matched > 0 {
				through = files[matched-1]
			}
			result.after = after
			if err = result.remove(ctx, root, files[:matched]); err != nil {
				return result, err
			}
			if matched < limit || budget.Count == 0 {
				break
			}
			remaining -= matched
		}
	}
	return result, nil
}
