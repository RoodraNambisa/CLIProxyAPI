package executor

import (
	"context"
	"errors"
	"sync"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// A service queue already holds its coordinator's resizable permit. Direct
// background attempts and legacy standalone executors use the fixed limit.
// Admission belongs to the operation, never to an inherited context value.
type reloginOrigin uint8

const (
	reloginManual reloginOrigin = iota
	reloginDirect
	reloginQueued
)

// One table per executor generation. Never run provider code, wait on a
// channel or cancel a context while holding mu.
type chatGPTWebReloginFlights struct {
	mu             sync.Mutex
	active         map[reloginKey]*chatGPTWebReloginFlight
	direct         chan struct{}
	queueOrigin    reloginOrigin
	onSlotAcquired func()
}

// Reinstalling a store can leave the same credential installation in
// memory. Waiters of different stores must never share a provider result.
type reloginKey struct {
	generation string
	store      uint64
}

type chatGPTWebReloginResult struct {
	auth    *cliproxyauth.Auth
	current bool
	err     error
}

type chatGPTWebReloginFlight struct {
	key               reloginKey
	queueAdmitted     bool
	done              chan struct{}
	cancel            context.CancelFunc
	modeChanged       chan struct{}
	waiters           int
	manualWaiters     int
	mode              chatGPTWebReloginMode
	restartBackground bool
	completed         bool
	canceling         bool
	result            chatGPTWebReloginResult
}

type chatGPTWebReloginMode uint8

const (
	chatGPTWebReloginModePending chatGPTWebReloginMode = iota
	chatGPTWebReloginModeManual
	chatGPTWebReloginModeBackground
)

// A non-nil owner context designates the only caller responsible for
// starting the provider and returning its work slot.
func (f *chatGPTWebReloginFlights) join(ctx context.Context, work *chatGPTWebWork, key reloginKey, origin reloginOrigin) (*chatGPTWebReloginFlight, context.Context, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		f.mu.Lock()
		flight := f.active[key]
		if flight == nil {
			life := work.admit(&work.relogins)
			if life == nil {
				f.mu.Unlock()
				return nil, nil, context.Canceled
			}
			owner, cancel := context.WithCancel(life)
			flight = &chatGPTWebReloginFlight{
				key: key, done: make(chan struct{}), cancel: cancel, waiters: 1, modeChanged: make(chan struct{}, 1),
				queueAdmitted: origin == reloginQueued,
			}
			if origin == reloginManual {
				flight.manualWaiters = 1
			}
			if f.active == nil {
				f.active = make(map[reloginKey]*chatGPTWebReloginFlight)
			}
			f.active[key] = flight
			f.mu.Unlock()
			return flight, owner, nil
		}
		if work.stopped() {
			f.mu.Unlock()
			return nil, nil, context.Canceled
		}
		if !flight.canceling {
			flight.waiters++
			if origin == reloginManual {
				flight.manualWaiters++
				signalReloginModeChange(flight)
			}
			f.mu.Unlock()
			return flight, nil, nil
		}
		f.mu.Unlock()
		select {
		case <-flight.done:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-work.lifetime().Done():
			return nil, nil, context.Canceled
		}
	}
}

func (f *chatGPTWebReloginFlights) wait(ctx context.Context, flight *chatGPTWebReloginFlight, origin reloginOrigin) chatGPTWebReloginResult {
	select {
	case <-flight.done:
		f.release(flight, origin)
		return flight.result
	case <-ctx.Done():
		if f.release(flight, origin) {
			flight.cancel()
		}
		if origin == reloginQueued && flight.queueAdmitted {
			// The worker returns its capacity only after the actual provider
			// has exited, even if cancellation was observed by the queue first.
			<-flight.done
		}
		return chatGPTWebReloginResult{err: ctx.Err()}
	}
}

func (f *chatGPTWebReloginFlights) complete(flight *chatGPTWebReloginFlight, result chatGPTWebReloginResult) {
	f.mu.Lock()
	if flight.restartBackground && errors.Is(result.err, context.Canceled) {
		result.err = errChatGPTWebReloginOwnershipChanged
	}
	flight.result = result
	flight.completed = true
	if flight.waiters == 0 && f.active[flight.key] == flight {
		delete(f.active, flight.key)
	}
	close(flight.done)
	f.mu.Unlock()
}

// release reports whether the released waiter was the final
// owner of a still-running acquisition.
func (f *chatGPTWebReloginFlights) release(flight *chatGPTWebReloginFlight, origin reloginOrigin) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if flight == nil || flight.waiters == 0 {
		return false
	}
	flight.waiters--
	if origin == reloginManual && flight.manualWaiters > 0 {
		flight.manualWaiters--
		signalReloginModeChange(flight)
	}
	lastWaiter := flight.waiters == 0 && !flight.completed
	manualOwnerReleased := !flight.completed && flight.waiters > 0 &&
		flight.manualWaiters == 0 && flight.mode == chatGPTWebReloginModeManual
	shouldCancel := lastWaiter || manualOwnerReleased
	if shouldCancel {
		flight.canceling = true
		flight.restartBackground = manualOwnerReleased
	}
	if flight.waiters == 0 && flight.completed && f.active[flight.key] == flight {
		delete(f.active, flight.key)
	}
	return shouldCancel
}

func signalReloginModeChange(flight *chatGPTWebReloginFlight) {
	if flight == nil || flight.modeChanged == nil {
		return
	}
	select {
	case flight.modeChanged <- struct{}{}:
	default:
	}
}

func (f *chatGPTWebReloginFlights) acquire(ctx context.Context, flight *chatGPTWebReloginFlight, pending func() bool) (background bool, release func(), ready bool) {
	slots := f.direct
	if slots == nil {
		slots = chatGPTWebBackgroundReloginSlots
	}
	for {
		f.mu.Lock()
		if flight == nil || flight.canceling || flight.completed {
			f.mu.Unlock()
			return false, nil, false
		}
		if flight.manualWaiters > 0 {
			flight.mode = chatGPTWebReloginModeManual
			f.mu.Unlock()
			return false, nil, true
		}
		if flight.queueAdmitted {
			flight.mode = chatGPTWebReloginModeBackground
			f.mu.Unlock()
			if f.onSlotAcquired != nil {
				f.onSlotAcquired()
			}
			return true, nil, true
		}
		f.mu.Unlock()
		if !pending() {
			return false, nil, false
		}
		select {
		case slots <- struct{}{}:
			f.mu.Lock()
			if flight.canceling || flight.completed {
				f.mu.Unlock()
				<-slots
				return false, nil, false
			}
			if flight.manualWaiters > 0 {
				flight.mode = chatGPTWebReloginModeManual
				f.mu.Unlock()
				<-slots
				return false, nil, true
			}
			flight.mode = chatGPTWebReloginModeBackground
			f.mu.Unlock()
			if f.onSlotAcquired != nil {
				f.onSlotAcquired()
			}
			return true, func() { <-slots }, true
		case <-ctx.Done():
			return false, nil, false
		case <-flight.modeChanged:
		}
	}
}
