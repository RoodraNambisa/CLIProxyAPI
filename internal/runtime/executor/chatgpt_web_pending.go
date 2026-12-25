package executor

// accountInfoWaitList holds at most one pending item per credential instance.
// Unlike the ready queue, these entries do not consume worker capacity. The
// scheduler lock covers the order, membership check and transfer into work.
type accountInfoWaitList[T any] struct {
	items     []accountInfoPendingItem[T]
	head      int
	positions map[string]int
}

type accountInfoPendingItem[T any] struct {
	key   string
	value T
}

func (q *accountInfoWaitList[T]) len() int { return len(q.positions) }

func (q *accountInfoWaitList[T]) has(key string) bool {
	_, ok := q.positions[key]
	return ok
}

func (q *accountInfoWaitList[T]) add(key string, value T) bool {
	if key == "" || q.has(key) {
		return false
	}
	if q.positions == nil {
		q.positions = make(map[string]int)
	}
	q.positions[key] = len(q.items)
	q.items = append(q.items, accountInfoPendingItem[T]{key, value})
	return true
}

// Callers check len before reading. The front always refers to a live item.
func (q *accountInfoWaitList[T]) front() (string, T) {
	item := q.items[q.head]
	return item.key, item.value
}

func (q *accountInfoWaitList[T]) remove(key string) {
	index, ok := q.positions[key]
	if !ok {
		return
	}
	delete(q.positions, key)
	// A later addition of the same key belongs at the end of the line.
	q.items[index] = accountInfoPendingItem[T]{}
	if q.len() == 0 {
		q.items = nil
		q.head = 0
		return
	}
	for q.items[q.head].key == "" {
		q.head++
	}
	if len(q.items) < 64 || q.len()*2 > len(q.items) {
		return
	}
	live := q.items[:0]
	for _, item := range q.items[q.head:] {
		if item.key != "" {
			q.positions[item.key] = len(live)
			live = append(live, item)
		}
	}
	clear(q.items[len(live):])
	q.items = live
	q.head = 0
}

func (q *accountInfoWaitList[T]) reset() {
	*q = accountInfoWaitList[T]{}
}
