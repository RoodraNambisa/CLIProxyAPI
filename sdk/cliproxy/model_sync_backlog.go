package cliproxy

// modelSyncBacklog is an ordered set of credential IDs, guarded by the
// owning modelSyncQueue.mu. Keeping links by ID lets cancellation unlink a
// task immediately, even when the oldest task cannot enter the worker queue.
// A later enqueue for the same ID joins at the tail.
type modelSyncBacklog struct {
	first, last string
	links       map[string]modelSyncLink
}

type modelSyncLink struct{ prev, next string }

func (b *modelSyncBacklog) push(id string) {
	if id == "" {
		return
	}
	if _, ok := b.links[id]; ok {
		return
	}
	if b.links == nil {
		b.links = make(map[string]modelSyncLink)
	}
	if b.last == "" {
		b.first = id
	} else {
		tail := b.links[b.last]
		tail.next = id
		b.links[b.last] = tail
	}
	b.links[id] = modelSyncLink{prev: b.last}
	b.last = id
}

func (b *modelSyncBacklog) remove(id string) {
	link, ok := b.links[id]
	if !ok {
		return
	}
	delete(b.links, id)
	if link.prev == "" {
		b.first = link.next
	} else {
		prev := b.links[link.prev]
		prev.next = link.next
		b.links[link.prev] = prev
	}
	if link.next == "" {
		b.last = link.prev
	} else {
		next := b.links[link.next]
		next.prev = link.prev
		b.links[link.next] = next
	}
}
