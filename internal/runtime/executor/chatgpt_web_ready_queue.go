package executor

import "iter"

// accountInfoReadyQueue owns FIFO order and its per-instance index. The
// scheduler holds its lock for every operation, including cursor iteration.
// A credential can have multiple manual tasks waiting on the same call.
type accountInfoReadyQueue struct {
	items    []chatGPTWebAccountInfoWork
	head     int
	count    int
	byTarget map[string]accountInfoPositions
}

// Most credentials only occur once. Keep the first position inline and
// allocate space for followers only when a duplicate is actually queued.
type accountInfoPositions struct {
	first     int
	followers []int
}

func (q *accountInfoReadyQueue) push(key string, work chatGPTWebAccountInfoWork) {
	if q.byTarget == nil {
		q.byTarget = make(map[string]accountInfoPositions)
	}
	index := len(q.items)
	q.items = append(q.items, work)
	q.index(key, index)
}

func (q *accountInfoReadyQueue) index(key string, index int) {
	positions, ok := q.byTarget[key]
	if !ok {
		positions.first = index
	} else {
		positions.followers = append(positions.followers, index)
	}
	q.byTarget[key] = positions
	q.count++
}

func (q *accountInfoReadyQueue) first(key string) *chatGPTWebAccountInfoWork {
	p, ok := q.byTarget[key]
	if !ok {
		return nil
	}
	return &q.items[p.first]
}

// Pointers are valid until the next queue mutation. An update may change the
// trigger or retry state, but cannot retarget the work.
func (q *accountInfoReadyQueue) matching(key string) iter.Seq[*chatGPTWebAccountInfoWork] {
	return func(yield func(*chatGPTWebAccountInfoWork) bool) {
		p, ok := q.byTarget[key]
		if !ok || !yield(&q.items[p.first]) {
			return
		}
		for _, index := range p.followers {
			if !yield(&q.items[index]) {
				return
			}
		}
	}
}

func (q *accountInfoReadyQueue) pop() (chatGPTWebAccountInfoWork, bool) {
	for q.head < len(q.items) {
		work := q.items[q.head]
		q.items[q.head] = chatGPTWebAccountInfoWork{}
		q.head++
		key := chatGPTWebAccountInfoTargetKey(work.target)
		if key == "" {
			continue
		}
		p := q.byTarget[key]
		if len(p.followers) == 0 {
			delete(q.byTarget, key)
		} else {
			p.first = p.followers[0]
			p.followers = p.followers[1:]
			if len(p.followers) == 0 {
				p.followers = nil
			}
			q.byTarget[key] = p
		}
		q.count--
		q.compact()
		return work, true
	}
	return chatGPTWebAccountInfoWork{}, false
}

func (q *accountInfoReadyQueue) remove(key string, release func(chatGPTWebAccountInfoWork)) {
	if q.first(key) == nil {
		return
	}
	for work := range q.matching(key) {
		release(*work)
		*work = chatGPTWebAccountInfoWork{}
		q.count--
	}
	delete(q.byTarget, key)
	q.compact()
}

// Cancellation and credential replacement can leave holes behind a live
// head for an arbitrary duration. Bound those holes even if no worker pops.
func (q *accountInfoReadyQueue) compact() {
	if q.count == 0 {
		q.reset()
		return
	}
	if len(q.items) < 64 || q.count*2 > len(q.items) {
		return
	}
	if q.head >= 1024 || q.count < len(q.items)-q.head {
		q.replace(q.items[q.head:])
	}
}

// Bulk cancellation filters a contiguous view in place before replacing it.
func (q *accountInfoReadyQueue) active() []chatGPTWebAccountInfoWork {
	if len(q.items)-q.head != q.count {
		q.replace(q.items[q.head:])
	}
	return q.items[q.head:]
}

func (q *accountInfoReadyQueue) replace(items []chatGPTWebAccountInfoWork) {
	if len(items) == 0 {
		q.reset()
		return
	}
	if q.byTarget == nil {
		q.byTarget = make(map[string]accountInfoPositions)
	} else {
		clear(q.byTarget)
	}
	q.head, q.count = 0, 0
	// The input may be a suffix of q.items. Move live items towards the front.
	dst := q.items[:0]
	for _, work := range items {
		key := chatGPTWebAccountInfoTargetKey(work.target)
		if key == "" {
			continue
		}
		q.index(key, len(dst))
		dst = append(dst, work)
	}
	if len(dst) < len(q.items) {
		clear(q.items[len(dst):])
	}
	q.items = dst
}

func (q *accountInfoReadyQueue) reset() {
	q.items = nil
	q.head, q.count = 0, 0
	clear(q.byTarget)
}
