package logging

import (
	"cmp"
	"container/heap"
	"slices"
)

// A directory stream is unordered. Count all entries, but keep only the
// newest requests and the main log generations needed for cursor recovery.
// The common case needs no heap operations until the first overflow.
type logCandidates []*LogFile

func (h logCandidates) Len() int           { return len(h) }
func (h logCandidates) Less(i, j int) bool { return candidateOrder(h[i], h[j]) < 0 }
func (h logCandidates) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *logCandidates) Push(x any)        { *h = append(*h, x.(*LogFile)) }
func (h *logCandidates) Pop() any {
	last := (*h)[len(*h)-1]
	*h = slices.Delete(*h, len(*h)-1, len(*h))
	return last
}

func candidateOrder(a, b *LogFile) int {
	if a.Kind == LogMain {
		if b.Kind != LogMain {
			return 1
		}
		if n := cmp.Compare(b.order, a.order); n != 0 {
			return n
		}
		return cmp.Compare(a.Name, b.Name)
	}
	if b.Kind == LogMain {
		return -1
	}
	return requestOrder(a, b)
}

func (v *logInventory) collect(files *logCandidates, f LogFile, limit int) {
	if !f.request() && f.Kind != LogMain {
		v.count(f, 1)
		return
	}
	if v.byName[f.Name] != nil {
		return
	}
	v.count(f, 1)
	if len(*files) < limit {
		retained := f
		*files = append(*files, &retained)
		v.byName[f.Name] = &retained
		return
	}
	if !v.partial {
		heap.Init(files)
		v.partial = true
	}
	oldest := (*files)[0]
	if candidateOrder(&f, oldest) <= 0 {
		return
	}
	delete(v.byName, oldest.Name)
	*oldest = f
	v.byName[f.Name] = oldest
	heap.Fix(files, 0)
}

func (v *logInventory) finish(files logCandidates) {
	slices.SortFunc(files, candidateOrder)
	for i, f := range files {
		if f.Kind == LogMain {
			delete(v.byName, f.Name)
			v.mains = append(v.mains, *f)
			files[i] = nil
			continue
		}
		v.byID[f.ID] = f
		v.pending++
	}
	v.requests = files[:len(files)-len(v.mains)]
}

// Publishing or replaying a notification is not a deletion. An evicted
// record is still on disk and remains in the aggregate. A name outside the
// retained window may already have been counted, so reconcile instead of
// guessing its contribution.
func (v *logInventory) mergeRequest(f LogFile, limit int) bool {
	if old := v.byName[f.Name]; old != nil {
		if old.ID == f.ID {
			if !old.inspected && f.inspected {
				*old = f
				v.pending--
			}
			return true
		}
		v.remove(old)
	}
	if len(v.requests)+len(v.mains) >= limit {
		alreadyPartial := v.partial
		v.partial = true
		if len(v.requests) == 0 || requestOrder(&f, v.requests[0]) <= 0 {
			if !alreadyPartial {
				v.count(f, 1)
				return true
			}
			return false
		}
		v.evictOldest()
	}
	v.add(f)
	return true
}
