package requestcapture

import (
	"container/list"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

// The process-wide count is only a fast negative lookup for deep executor
// contexts. Session ownership and data always stay local to their server.
var activeStores atomic.Int64

// Store is private to a server. The zero value is idle and has no background work.
type Store struct {
	active   atomic.Pointer[Session]
	mu       sync.Mutex
	current  *Session
	instance string
	budget   atomic.Int64
	closed   bool
}

type readerGeneration struct {
	count  atomic.Int32
	ctx    context.Context
	cancel context.CancelFunc
}

func newReaders() *readerGeneration {
	ctx, cancel := context.WithCancel(context.Background())
	return &readerGeneration{ctx: ctx, cancel: cancel}
}

type Session struct {
	readers        *readerGeneration
	claimedNext    atomic.Bool
	waitingBytes   atomic.Int64
	waitingPackets atomic.Int64
	store          *Store
	policy
	id               string
	owner            [32]byte
	started, expires time.Time
	done             chan struct{}
	jobs             chan *part
	pressure         chan struct{}
	limit            int64

	mu              sync.Mutex
	stopped         time.Time
	dead            bool
	claimed         *Record
	byID            map[string]*Record
	byRequest       map[string]map[*Record]struct{}
	order, finished list.List
	active          int
	serial          uint64
	dropped         int64
	truncated       atomic.Int64
	version         atomic.Uint64
}

func keyDigest(key string) ([32]byte, bool) {
	if len(key) != 64 {
		return [32]byte{}, false
	}
	v, err := hex.DecodeString(key)
	if err != nil {
		return [32]byte{}, false
	}
	return sha256.Sum256(v), true
}

func (s *Session) owned(key string) bool {
	digest, ok := keyDigest(key)
	return ok && subtle.ConstantTimeCompare(s.owner[:], digest[:]) == 1
}

func (b *Store) Active() *Session {
	if b == nil {
		return nil
	}
	return b.active.Load()
}

func (b *Store) Current(key string) (string, *SessionInfo) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.instance == "" {
		b.instance = uuid.NewString()
	}
	b.maintainLocked(time.Now())
	if b.current == nil {
		return b.instance, nil
	}
	info := b.current.Info(key)
	return b.instance, &info
}

func (s *Session) Info(key string) SessionInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := SessionInfo{
		ID: s.id, Running: s.stopped.IsZero() && !s.dead, Owned: s.owned(key), Started: s.started, Expires: s.expires, Mode: s.mode,
		Retention: s.retention, MemoryMiB: s.limits.MemoryMiB, Records: s.limits.Records, RecordKiB: s.limits.RecordKiB, InFlight: s.limits.InFlight,
		Retained: s.store.budget.Load(), Active: s.active, Completed: s.finished.Len(), Dropped: s.dropped, Truncated: s.truncated.Load(), Version: s.version.Load(),
	}
	if !s.stopped.IsZero() {
		t := s.stopped
		st.Stopped = &t
	}
	return st
}

func (b *Store) Start(key string, o Options, c config.RequestCapturePolicy) (*Session, error) {
	owner, ok := keyDigest(key)
	if !ok {
		return nil, ErrForbidden
	}
	p, err := normalize(o, c)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	b.maintainLocked(now)
	if b.closed {
		return nil, ErrForbidden
	}
	if b.current != nil {
		// A retried start must never extend the lifetime or start a second capture.
		if b.current.owned(key) && reflect.DeepEqual(b.current.policy, p) {
			return b.current, nil
		}
		return nil, ErrConflict
	}
	// Only descriptors go through this channel. Byte reservations cover the
	// actual payload. Keep at least a burst of four parts per 500 simultaneous
	// small requests on installations that have allocated enough memory.
	queueDepth := min(8192, max(256, p.limits.MemoryMiB*32))
	s := &Session{readers: newReaders(), store: b, policy: p, id: uuid.NewString(), owner: owner, started: now, expires: now.Add(time.Duration(p.duration) * time.Second),
		limit: int64(p.limits.MemoryMiB) << 20, done: make(chan struct{}), jobs: make(chan *part, queueDepth), pressure: make(chan struct{}, 1),
		byID: map[string]*Record{}, byRequest: map[string]map[*Record]struct{}{}}
	s.version.Store(1)
	b.current = s
	activeStores.Add(1)
	b.active.Store(s)
	go s.run()
	for range 2 {
		go s.process()
	}
	return s, nil
}

func (b *Store) Lookup(id, key string) (*Session, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maintainLocked(time.Now())
	if b.current == nil || b.current.id != id {
		return nil, ErrGone
	}
	if !b.current.owned(key) {
		return nil, ErrForbidden
	}
	return b.current, nil
}

// Destroy permits an explicit emergency revocation by a management administrator.
func (b *Store) Destroy(id, key string, confirmed bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.current == nil || b.current.id != id {
		return ErrGone
	}
	if !confirmed && !b.current.owned(key) {
		return ErrForbidden
	}
	b.destroyLocked()
	return nil
}

func (b *Store) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.destroyLocked()
}

func (b *Store) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	b.destroyLocked()
}

func (b *Store) destroyLocked() {
	if s := b.current; s != nil {
		s.mu.Lock()
		s.deactivate()
		s.dead = true
		close(s.done)
		s.clearLocked()
		s.mu.Unlock()
		b.current = nil
	}
}

func (s *Session) run() {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			s.store.mu.Lock()
			if s == s.store.current {
				s.store.maintainLocked(time.Now())
			}
			s.store.mu.Unlock()
		case <-s.pressure:
			s.mu.Lock()
			// Leave the newest record available even if it fills the budget.
			for s.finished.Len() > 1 && s.store.budget.Load() > s.limit*7/8 {
				s.removeLocked(s.finished.Front().Value.(*Record))
			}
			s.mu.Unlock()
		}
	}
}

func (b *Store) maintainLocked(now time.Time) {
	s := b.current
	if s == nil {
		return
	}
	s.mu.Lock()
	if !now.Before(s.expires) && s.stopped.IsZero() {
		s.stopLocked(s.expires)
	}
	for e := s.finished.Front(); e != nil; e = s.finished.Front() {
		r := e.Value.(*Record)
		if now.Before(r.until) {
			break
		}
		s.removeLocked(r)
	}
	expired := !s.stopped.IsZero() && !now.Before(s.stopped.Add(time.Duration(s.retention)*time.Second))
	s.mu.Unlock()
	if expired {
		b.destroyLocked()
	}
}

func (s *Session) deactivate() {
	if s.store.active.CompareAndSwap(s, nil) {
		activeStores.Add(-1)
	}
}

func (s *Session) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dead && s.stopped.IsZero() {
		s.stopLocked(time.Now())
	}
}

func (s *Session) stopLocked(now time.Time) {
	s.stopped = now
	s.deactivate()
	// Active records are always finalized here or by Finish, never by both.
	for e := s.order.Front(); e != nil; {
		next := e.Next()
		r := e.Value.(*Record)
		if r.completed == nil {
			if !r.visible {
				s.removeLocked(r)
			} else {
				r.end(now, 0, "stopped")
				s.completeLocked(r, now)
			}
		}
		e = next
	}
	s.trimLocked()
	s.version.Add(1)
}

func (s *Session) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clearLocked()
}

func (s *Session) clearLocked() {
	s.readers.cancel()
	if !s.dead {
		s.readers = newReaders()
	}
	for e := s.order.Back(); e != nil; e = s.order.Back() {
		s.removeLocked(e.Value.(*Record))
	}
	s.claimed = nil
	s.byID = make(map[string]*Record)
	s.byRequest = make(map[string]map[*Record]struct{})
	// Disposal above invalidated every queued descriptor and prevents new
	// submissions from the previous generation while the admission lock is held.
	for len(s.jobs) > 0 {
		select {
		case <-s.jobs:
		default:
		}
	}
	s.claimedNext.Store(false)
	s.dropped = 0
	s.truncated.Store(0)
	s.version.Add(1)
}

func (s *Session) removeLocked(r *Record) {
	s.order.Remove(r.entry)
	delete(s.byID, r.id)
	if m := s.byRequest[r.requestID]; m != nil {
		delete(m, r)
		if len(m) == 0 {
			delete(s.byRequest, r.requestID)
		}
	}
	if r.completed != nil {
		s.finished.Remove(r.completed)
	} else {
		s.active--
	}
	if s.claimed == r {
		s.claimed = nil
	}
	r.dispose()
	s.version.Add(1)
}

func (s *Session) completeLocked(r *Record, now time.Time) {
	s.active--
	r.until = now.Add(time.Duration(s.retention) * time.Second)
	r.completed = s.finished.PushBack(r)
}

func (s *Session) trimLocked() {
	for s.finished.Len() > s.limits.Records {
		s.removeLocked(s.finished.Front().Value.(*Record))
	}
}

func (s *Session) reserve(n int64, metadata bool) bool {
	limit := s.limit
	if !metadata {
		limit -= min(1<<20, limit/16)
	}
	for {
		used := s.store.budget.Load()
		if used+n > limit*7/8 {
			select {
			case s.pressure <- struct{}{}:
			default:
			}
		}
		if n < 0 || n > limit-used {
			return false
		}
		if s.store.budget.CompareAndSwap(used, used+n) {
			return true
		}
	}
}

func (s *Session) release(n int64)       { s.store.budget.Add(-n) }
func (s *Session) Version() uint64       { return s.version.Load() }
func (s *Session) Done() <-chan struct{} { return s.done }

// BeginRead bounds active readers per generation. Old readers can only
// release their own permits. Clearing signals their writes to stop.
func (s *Session) BeginRead() (context.Context, func(), error) {
	s.mu.Lock()
	epoch, dead := s.readers, s.dead
	s.mu.Unlock()
	if dead || epoch.ctx.Err() != nil {
		return nil, nil, ErrGone
	}
	if epoch.count.Add(1) > 4 {
		epoch.count.Add(-1)
		return nil, nil, ErrBusy
	}
	return epoch.ctx, func() { epoch.count.Add(-1) }, nil
}

const maxQueuedPackets = 64 << 10

func (s *Session) enqueueBytes(n int64) bool {
	// Each descriptor represents a single direction. Bound the messages behind
	// it independently, leaving room for metadata and finished, clean content.
	if s.waitingPackets.Add(1) > maxQueuedPackets {
		s.waitingPackets.Add(-1)
		return false
	}
	if s.waitingBytes.Add(n) > min(s.limit/2, 256<<20) {
		s.returnQueue(1, n)
		return false
	}
	return true
}

func (s *Session) returnQueue(count, bytes int64) {
	if count == 0 {
		return
	}
	s.waitingBytes.Add(-bytes)
	s.waitingPackets.Add(-count)
}
