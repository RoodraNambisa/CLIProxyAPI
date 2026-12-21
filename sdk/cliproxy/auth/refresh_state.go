package auth

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

// refreshCoordinatorState is manager-local. Only publication of the auto
// refresh loop and its cancel function share the credential transaction lock.
type refreshCoordinatorState struct {
	// Invalidate a pending Start when Stop or another Start wins while draining.
	revision    uint64
	cancel      context.CancelFunc
	loop        *authAutoRefreshLoop
	keys        refreshKeys
	linked      singleflight.Group
	prepare     singleflight.Group
	web         webRefreshFlights
	leases      refreshLeases
	commit      refreshCommitPolicy
	persistence atomic.Pointer[refreshPersistenceCoordinator]
}

type refreshCommitPolicy struct {
	attemptTimeout time.Duration
	maxAttempts    int
	applyObserved  func(string)
	retryObserved  func(string, int)
}

type refreshKeys struct {
	mu   sync.Mutex
	byID sync.Map // Lock-free commit observers must not join credential mutations.
}

// Each web flight owns one executor lease and blocks routing exactly once,
// regardless of how many waiting requests cancel.
type webRefreshFlights struct {
	mu      sync.Mutex
	active  map[string]*chatGPTWebRequestRefreshFlight
	metrics chatGPTWebRequestRefreshMetrics
}

func (f *webRefreshFlights) join(key, id string, unauthorized bool, life *executorLifecycle, scheduler *authScheduler) (*chatGPTWebRequestRefreshFlight, func(), error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if active := f.active[key]; active != nil {
		if unauthorized {
			f.metrics.deduplicated.Add(1)
		}
		return active, nil, nil
	}
	release, err := life.beginRefresh()
	if err != nil {
		return nil, nil, err
	}
	if f.active == nil {
		f.active = make(map[string]*chatGPTWebRequestRefreshFlight)
	}
	flight := &chatGPTWebRequestRefreshFlight{done: make(chan struct{})}
	f.active[key] = flight
	if unauthorized {
		f.metrics.queued.Add(1)
	}
	if scheduler != nil {
		scheduler.blockAuthRequestRefresh(id)
	}
	return flight, release, nil
}

func (f *webRefreshFlights) forget(key string, flight *chatGPTWebRequestRefreshFlight) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.active[key] == flight {
		delete(f.active, key)
	}
}

// Enrollment runs under Manager.mu before the instance can be retired. No
// release or cleanup wait needs to lock the rest of the credential directory.
type refreshLeases struct {
	mu        sync.Mutex
	running   map[*authInstanceState]map[chan struct{}]struct{}
	waitLimit time.Duration
}

func (l *refreshLeases) track(instance *authInstanceState, release func() bool) func() bool {
	done := make(chan struct{})
	l.mu.Lock()
	if l.running == nil {
		l.running = make(map[*authInstanceState]map[chan struct{}]struct{})
	}
	tracked := l.running[instance]
	if tracked == nil {
		tracked = make(map[chan struct{}]struct{})
		l.running[instance] = tracked
	}
	tracked[done] = struct{}{}
	l.mu.Unlock()
	return sync.OnceValue(func() bool {
		retired := release()
		l.mu.Lock()
		delete(tracked, done)
		if len(tracked) == 0 {
			delete(l.running, instance)
		}
		close(done)
		l.mu.Unlock()
		return retired
	})
}

func (l *refreshLeases) pending(instance *authInstanceState) []<-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	tracked := l.running[instance]
	wait := make([]<-chan struct{}, 0, len(tracked))
	for done := range tracked {
		wait = append(wait, done)
	}
	return wait
}
