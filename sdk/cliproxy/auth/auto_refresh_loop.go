package auth

import (
	"container/heap"
	"context"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

type authAutoRefreshLoop struct {
	source      refreshScheduleSource
	interval    time.Duration
	concurrency int

	mu    sync.Mutex
	queue refreshMinHeap
	index map[string]*refreshHeapItem
	dirty map[string]struct{}

	wakeCh chan struct{}
	jobs   chan authRefreshJob
	done   chan struct{}
}

type authRefreshJob struct {
	authID       string
	expected     *Auth
	pendingUntil time.Time
}

func newAuthAutoRefreshLoop(source refreshScheduleSource, interval time.Duration, concurrency int) *authAutoRefreshLoop {
	if interval <= 0 {
		interval = refreshCheckInterval
	}
	if concurrency <= 0 {
		concurrency = refreshMaxConcurrency
	}
	jobBuffer := concurrency * 4
	if jobBuffer < 64 {
		jobBuffer = 64
	}
	return &authAutoRefreshLoop{
		source:      source,
		interval:    interval,
		concurrency: concurrency,
		index:       make(map[string]*refreshHeapItem),
		dirty:       make(map[string]struct{}),
		wakeCh:      make(chan struct{}, 1),
		jobs:        make(chan authRefreshJob, jobBuffer),
		done:        make(chan struct{}),
	}
}

func (l *authAutoRefreshLoop) queueReschedule(authID string) {
	if l == nil || authID == "" {
		return
	}
	l.mu.Lock()
	l.dirty[authID] = struct{}{}
	l.mu.Unlock()
	select {
	case l.wakeCh <- struct{}{}:
	default:
	}
}

func (l *authAutoRefreshLoop) run(ctx context.Context) {
	if l == nil {
		return
	}
	defer close(l.done)
	if l.source == nil {
		return
	}

	workers := l.concurrency
	if workers <= 0 {
		workers = refreshMaxConcurrency
	}
	var workerWG sync.WaitGroup
	workerWG.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer workerWG.Done()
			l.worker(ctx)
		}()
	}

	l.loop(ctx)
	workerWG.Wait()
	l.releaseQueuedJobs()
}

func (l *authAutoRefreshLoop) worker(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case job := <-l.jobs:
			if job.authID == "" {
				continue
			}
			if ctx.Err() != nil {
				l.source.clearRefreshPendingJob(job)
				return
			}
			l.source.refreshAuthJob(ctx, job)
			l.queueReschedule(job.authID)
		}
	}
}

func (l *authAutoRefreshLoop) wait(timeout time.Duration) bool {
	if l == nil {
		return true
	}
	if timeout <= 0 {
		<-l.done
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-l.done:
		return true
	case <-timer.C:
		return false
	}
}

func (l *authAutoRefreshLoop) rebuild(now time.Time) {
	ids := l.source.refreshCandidateIDs()
	queue := make(refreshMinHeap, 0, len(ids))
	index := make(map[string]*refreshHeapItem, len(ids))
	for _, id := range ids {
		decision := l.source.scheduleRefresh(id, now, l.interval, false)
		if decision.next.IsZero() {
			continue
		}
		item := &refreshHeapItem{id: id, next: decision.next, index: len(queue)}
		queue = append(queue, item)
		index[id] = item
	}
	heap.Init(&queue)
	l.mu.Lock()
	l.queue = queue
	l.index = index
	l.mu.Unlock()
}

func (l *authAutoRefreshLoop) loop(ctx context.Context) {
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()

	var timerCh <-chan time.Time
	l.resetTimer(timer, &timerCh, time.Now())

	for {
		select {
		case <-ctx.Done():
			return
		case <-l.wakeCh:
			now := time.Now()
			l.applyDirty(now)
			l.resetTimer(timer, &timerCh, now)
		case <-timerCh:
			now := time.Now()
			l.handleDue(ctx, now)
			l.applyDirty(now)
			l.resetTimer(timer, &timerCh, now)
		}
	}
}

func (l *authAutoRefreshLoop) resetTimer(timer *time.Timer, timerCh *<-chan time.Time, now time.Time) {
	next, ok := l.peek()
	if !ok {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		*timerCh = nil
		return
	}

	wait := next.Sub(now)
	if wait < 0 {
		wait = 0
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(wait)
	*timerCh = timer.C
}

func (l *authAutoRefreshLoop) peek() (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.queue) == 0 {
		return time.Time{}, false
	}
	return l.queue[0].next, true
}

func (l *authAutoRefreshLoop) handleDue(ctx context.Context, now time.Time) {
	due := l.popDue(now)
	if len(due) == 0 {
		return
	}
	if log.IsLevelEnabled(log.DebugLevel) {
		log.Debugf("auto-refresh scheduler due auths: %d", len(due))
	}
	for _, authID := range due {
		l.handleDueAuth(ctx, now, authID)
	}
}

func (l *authAutoRefreshLoop) popDue(now time.Time) []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	var due []string
	for len(l.queue) > 0 {
		item := l.queue[0]
		if item == nil || item.next.After(now) {
			break
		}
		popped := heap.Pop(&l.queue).(*refreshHeapItem)
		if popped == nil {
			continue
		}
		delete(l.index, popped.id)
		due = append(due, popped.id)
	}
	return due
}

func (l *authAutoRefreshLoop) handleDueAuth(ctx context.Context, now time.Time, authID string) {
	if authID == "" || ctx.Err() != nil {
		return
	}
	decision := l.source.scheduleRefresh(authID, now, l.interval, true)
	if decision.job.authID == "" {
		l.schedule(authID, decision.next)
		return
	}
	select {
	case <-ctx.Done():
		l.source.clearRefreshPendingJob(decision.job)
	case l.jobs <- decision.job:
	}
}

func (l *authAutoRefreshLoop) schedule(id string, next time.Time) {
	if next.IsZero() {
		l.remove(id)
		return
	}
	l.upsert(id, next)
}

func (l *authAutoRefreshLoop) releaseQueuedJobs() {
	if l == nil || l.source == nil {
		return
	}
	for {
		select {
		case job := <-l.jobs:
			l.source.clearRefreshPendingJob(job)
		default:
			return
		}
	}
}

func (l *authAutoRefreshLoop) applyDirty(now time.Time) {
	for _, id := range l.drainDirty() {
		l.schedule(id, l.source.scheduleRefresh(id, now, l.interval, false).next)
	}
}

func (l *authAutoRefreshLoop) drainDirty() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.dirty) == 0 {
		return nil
	}
	out := make([]string, 0, len(l.dirty))
	for authID := range l.dirty {
		out = append(out, authID)
		delete(l.dirty, authID)
	}
	return out
}

func (l *authAutoRefreshLoop) upsert(authID string, next time.Time) {
	if authID == "" || next.IsZero() {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if item, ok := l.index[authID]; ok && item != nil {
		item.next = next
		heap.Fix(&l.queue, item.index)
		return
	}
	item := &refreshHeapItem{id: authID, next: next}
	heap.Push(&l.queue, item)
	l.index[authID] = item
}

func (l *authAutoRefreshLoop) remove(authID string) {
	if authID == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	item, ok := l.index[authID]
	if !ok || item == nil {
		return
	}
	heap.Remove(&l.queue, item.index)
	delete(l.index, authID)
}

type refreshHeapItem struct {
	id    string
	next  time.Time
	index int
}

type refreshMinHeap []*refreshHeapItem

func (h refreshMinHeap) Len() int { return len(h) }

func (h refreshMinHeap) Less(i, j int) bool {
	return h[i].next.Before(h[j].next)
}

func (h refreshMinHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *refreshMinHeap) Push(x any) {
	item, ok := x.(*refreshHeapItem)
	if !ok || item == nil {
		return
	}
	item.index = len(*h)
	*h = append(*h, item)
}

func (h *refreshMinHeap) Pop() any {
	old := *h
	n := len(old)
	if n == 0 {
		return (*refreshHeapItem)(nil)
	}
	item := old[n-1]
	item.index = -1
	*h = old[:n-1]
	return item
}
