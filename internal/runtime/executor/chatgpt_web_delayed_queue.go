package executor

import (
	"container/heap"
	"time"
)

type chatGPTWebAccountInfoSchedule struct {
	key       string
	targetKey string
	due       time.Time
	work      chatGPTWebAccountInfoWork
	seq       uint64
	index     int
}

type chatGPTWebAccountInfoScheduleHeap []*chatGPTWebAccountInfoSchedule

func (h chatGPTWebAccountInfoScheduleHeap) Len() int { return len(h) }
func (h chatGPTWebAccountInfoScheduleHeap) Less(i, j int) bool {
	return h[i].precedes(h[j])
}
func (h chatGPTWebAccountInfoScheduleHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *chatGPTWebAccountInfoScheduleHeap) Push(value any) {
	item := value.(*chatGPTWebAccountInfoSchedule)
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *chatGPTWebAccountInfoScheduleHeap) Pop() any {
	old := *h
	last := len(old) - 1
	item := old[last]
	old[last] = nil
	*h = old[:last]
	item.index = -1
	return item
}

// accountInfoScheduleQueue owns the deadline heap, both lookup indexes and
// the count of delayed task slots. The scheduler holds its existing mutex
// throughout a transition. This queue owns no locks, workers or epoch leases.
type accountInfoScheduleQueue struct {
	heap     chatGPTWebAccountInfoScheduleHeap
	byKey    map[string]*chatGPTWebAccountInfoSchedule
	byTarget map[string]map[string]*chatGPTWebAccountInfoSchedule
	tasks    int
	sequence uint64
}

func (q *accountInfoScheduleQueue) reset() { *q = accountInfoScheduleQueue{} }

func (entry *chatGPTWebAccountInfoSchedule) precedes(other *chatGPTWebAccountInfoSchedule) bool {
	if entry.due.Equal(other.due) {
		return entry.seq < other.seq
	}
	return entry.due.Before(other.due)
}

func (q *accountInfoScheduleQueue) firstFor(target string, tasksOnly bool) *chatGPTWebAccountInfoSchedule {
	var first *chatGPTWebAccountInfoSchedule
	for _, entry := range q.byTarget[target] {
		if entry == nil || (tasksOnly && entry.work.taskID == "") {
			continue
		}
		if first == nil || entry.precedes(first) {
			first = entry
		}
	}
	return first
}

func (q *accountInfoScheduleQueue) peek() *chatGPTWebAccountInfoSchedule {
	if len(q.heap) == 0 {
		return nil
	}
	return q.heap[0]
}

// put returns the displaced work so its caller can release the original lease.
// Replacing an existing task in a saturated queue requires no additional slot.
func (q *accountInfoScheduleQueue) put(key, target string, due time.Time, work chatGPTWebAccountInfoWork, capacity int) (chatGPTWebAccountInfoWork, bool) {
	entry := q.byKey[key]
	var previous chatGPTWebAccountInfoWork
	wasTask := entry != nil && entry.work.taskID != ""
	isTask := work.taskID != ""
	if isTask && !wasTask && q.tasks >= capacity {
		return previous, false
	}
	if entry == nil {
		entry = &chatGPTWebAccountInfoSchedule{key: key, work: work, targetKey: target, index: -1}
		q.insert(entry, due)
		return previous, true
	}

	previous = entry.work
	if entry.targetKey != target {
		q.unindex(entry)
		entry.targetKey = target
		q.index(entry)
	}
	entry.work = work
	if wasTask != isTask {
		if isTask {
			q.tasks++
		} else {
			q.tasks--
		}
	}
	q.move(entry, due)
	return previous, true
}

// insert accepts a new entry or one that was just removed and could not
// enter the ready queue. Reuse its storage on backpressure.
func (q *accountInfoScheduleQueue) insert(entry *chatGPTWebAccountInfoSchedule, due time.Time) {
	if q.byKey == nil {
		q.byKey = make(map[string]*chatGPTWebAccountInfoSchedule)
	}
	q.byKey[entry.key] = entry
	q.index(entry)
	if entry.work.taskID != "" {
		q.tasks++
	}
	q.move(entry, due)
}

func (q *accountInfoScheduleQueue) move(entry *chatGPTWebAccountInfoSchedule, due time.Time) {
	q.sequence++
	entry.due, entry.seq = due, q.sequence
	if entry.index < 0 {
		heap.Push(&q.heap, entry)
	} else {
		heap.Fix(&q.heap, entry.index)
	}
}

func (q *accountInfoScheduleQueue) remove(key string) *chatGPTWebAccountInfoSchedule {
	entry := q.byKey[key]
	if entry == nil {
		return nil
	}
	delete(q.byKey, key)
	q.unindex(entry)
	if entry.work.taskID != "" {
		q.tasks--
	}
	heap.Remove(&q.heap, entry.index)
	return entry
}

func (q *accountInfoScheduleQueue) index(entry *chatGPTWebAccountInfoSchedule) {
	if q.byTarget == nil {
		q.byTarget = make(map[string]map[string]*chatGPTWebAccountInfoSchedule)
	}
	bucket := q.byTarget[entry.targetKey]
	if bucket == nil {
		bucket = make(map[string]*chatGPTWebAccountInfoSchedule)
		q.byTarget[entry.targetKey] = bucket
	}
	bucket[entry.key] = entry
}

func (q *accountInfoScheduleQueue) unindex(entry *chatGPTWebAccountInfoSchedule) {
	bucket := q.byTarget[entry.targetKey]
	delete(bucket, entry.key)
	if len(bucket) == 0 {
		delete(q.byTarget, entry.targetKey)
	}
}
