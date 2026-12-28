package live

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const (
	callSessionLifetime = time.Hour
	maxStoredCalls      = 1024
)

var callIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

var errCallIDConflict = errors.New("realtime call ID is already registered")

type callOwner [sha256.Size]byte

func requestCallOwner(c *gin.Context) (callOwner, bool) {
	if c == nil || strings.TrimSpace(c.GetString("apiKey")) == "" {
		return callOwner{}, false
	}
	if grant, temporary := clientSecretAuthorization(c); temporary {
		return grant.owner, grant.owner != (callOwner{})
	}
	// Store only an ownership digest, never a caller's key or the Gin context.
	identity, _ := json.Marshal([]string{"codex-live-owner-v1", c.GetString("accessProvider"), c.GetString("apiKey")})
	return sha256.Sum256(identity), true
}

type liveCall struct {
	project         *projectCall
	allowBackend    func(string) bool
	control         *autoControl
	usage           *sessionUsage
	mediaDone       <-chan struct{}
	alpha           string
	id              string
	owner           callOwner
	lease           *auth.CodexLiveLease
	secretPrincipal string
	onClose         func()
	once            sync.Once
}

func (s *liveCall) close() {
	s.once.Do(func() {
		s.control.stop()
		if s.onClose != nil {
			s.onClose()
		}
		if s.project == nil || !s.project.primary {
			s.usage.finish()
			s.lease.Close()
		}
	})
}

type callEntry struct {
	hangingUp       bool
	dropAfterHangup bool
	call            *liveCall
	claimed         bool
	expiry          uint64
	timer           *time.Timer
	stop            func() bool
}

// callStore never replaces a call with the same ID. A timer or retirement
// callback may remove only its exact entry, not a later call reusing the ID.
type callStore struct {
	mu      sync.Mutex
	entries map[string]*callEntry
	// In-flight cleanup and automatic setup both exclude duplicate IDs.
	heldIDs  map[string]struct{}
	closed   bool
	lifetime time.Duration
	capacity int
	reserved int
}

func newCallStore() *callStore {
	return &callStore{entries: make(map[string]*callEntry), lifetime: callSessionLifetime, capacity: maxStoredCalls}
}

// A public Live relay needs a slot before the upstream assigns its ID.
// Pending and published calls share the same capacity across hot reloads.
type callReservation struct {
	store   *callStore
	pending bool   // protected by store.mu
	id      string // reserved while checking the control channel
}

func (s *callStore) reserve() *callReservation {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || len(s.entries)+s.reserved >= s.capacity {
		return nil
	}
	s.reserved++
	return &callReservation{store: s, pending: true}
}

// holdID excludes calls that might otherwise attach to or roll back another
// owner's sideband. No entry is visible to downstream callers during setup.
func (r *callReservation) holdID(id string) bool {
	s := r.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if !r.pending || s.closed || s.entries[id] != nil {
		return false
	}
	if _, busy := s.heldIDs[id]; busy {
		return false
	}
	if s.heldIDs == nil {
		s.heldIDs = make(map[string]struct{})
	}
	if r.id != "" {
		delete(s.heldIDs, r.id)
	}
	r.id = id
	s.heldIDs[id] = struct{}{}
	return true
}

func (r *callReservation) release() {
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	if r.pending {
		delete(r.store.heldIDs, r.id)
		r.pending = false
		r.store.reserved--
	}
}

func (r *callReservation) publish(call *liveCall) error {
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	if !r.pending {
		return context.Canceled
	}
	delete(r.store.heldIDs, r.id)
	r.pending = false
	r.store.reserved--
	return r.store.putLocked(call)
}

func (s *callStore) put(call *liveCall) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.putLocked(call)
}

func (s *callStore) putLocked(call *liveCall) error {
	if call == nil || !callIDPattern.MatchString(call.id) || call.owner == (callOwner{}) || call.lease == nil {
		return errors.New("invalid realtime call ownership")
	}
	if s.closed {
		return context.Canceled
	}
	if errCtx := context.Cause(call.lease.Context()); errCtx != nil {
		return errCtx
	}
	if _, pending := s.heldIDs[call.id]; pending || s.entries[call.id] != nil {
		return errCallIDConflict
	}
	if len(s.entries)+s.reserved >= s.capacity {
		return errors.New("realtime call registry is at capacity")
	}
	entry := &callEntry{call: call}
	s.entries[call.id] = entry
	s.scheduleExpiry(entry)
	entry.stop = context.AfterFunc(call.lease.Context(), func() { s.remove(call) })
	return nil
}

// holdFreeID blocks publication while a detached reference is registered
// or a malformed call is rolled back. It consumes no ongoing media slot.
// A duplicate must never cause an attach or hangup of another session.
func (s *callStore) holdFreeID(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.entries[id] != nil {
		return false
	}
	if _, pending := s.heldIDs[id]; pending {
		return false
	}
	if s.heldIDs == nil {
		s.heldIDs = make(map[string]struct{})
	}
	s.heldIDs[id] = struct{}{}
	return true
}

func (s *callStore) releaseHeldID(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.heldIDs, id)
}

// find and claim authenticate ownership before revealing busy state. Hangup
// uses find so it remains possible while a sideband connection owns the claim.
func (s *callStore) find(id string, owner callOwner) *liveCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.entries[id]
	if entry == nil || entry.call.owner != owner || entry.call.lease.Context().Err() != nil {
		return nil
	}
	return entry.call
}

func (s *callStore) claim(id string, owner callOwner) (*liveCall, bool) {
	return s.claimForGrant(id, owner, "")
}

func (s *callStore) claimForGrant(id string, owner callOwner, secretPrincipal string) (*liveCall, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.entries[id]
	if entry == nil || entry.call.owner != owner || (secretPrincipal != "" && entry.call.secretPrincipal != secretPrincipal) || entry.call.lease.Context().Err() != nil {
		return nil, false
	}
	if entry.claimed || entry.hangingUp {
		return nil, true
	}
	entry.claimed = true
	entry.expiry++
	entry.timer.Stop()
	return entry.call, false
}

func (s *callStore) release(call *liveCall) {
	s.mu.Lock()
	entry := s.entries[call.id]
	if entry != nil && entry.call == call && entry.claimed {
		entry.claimed = false
		s.scheduleExpiry(entry)
	}
	s.mu.Unlock()
	if call.usage.upstreamClosed() {
		s.finishClosed(call)
	}
}

// Do not close peers from an event callback. Let both forwarding paths
// deliver their final messages and end naturally, in either order.
func (s *callStore) finishClosed(call *liveCall) {
	if call.mediaDone != nil {
		select {
		case <-call.mediaDone:
		default:
			return
		}
	}
	s.mu.Lock()
	entry := s.entries[call.id]
	if entry == nil || entry.call != call || entry.claimed {
		s.mu.Unlock()
		return
	}
	if entry.hangingUp {
		entry.dropAfterHangup = true
		s.mu.Unlock()
		return
	}
	delete(s.entries, call.id)
	s.mu.Unlock()
	closeCallEntry(entry)
}

// Only an authenticated hangup can infer termination from a 404. During
// hangup no new sideband can claim this entry. With direct WebRTC and no
// sideband we cannot observe the peer's own session.close.
func (s *callStore) missingIsTerminal(call *liveCall) bool {
	if call.usage.upstreamClosed() {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.entries[call.id]
	return entry != nil && entry.call == call && !entry.claimed && call.mediaDone == nil
}

func (s *callStore) scheduleExpiry(entry *callEntry) {
	entry.expiry++
	version := entry.expiry
	entry.timer = time.AfterFunc(s.lifetime, func() { s.expire(entry, version) })
}

func (s *callStore) expire(entry *callEntry, version uint64) {
	s.mu.Lock()
	if s.entries[entry.call.id] != entry || entry.claimed || entry.expiry != version {
		s.mu.Unlock()
		return
	}
	if entry.hangingUp {
		// Expiry raced with a request that still owns the upstream lease.
		s.scheduleExpiry(entry)
		s.mu.Unlock()
		return
	}
	delete(s.entries, entry.call.id)
	s.mu.Unlock()
	closeCallEntry(entry)
}

func (s *callStore) remove(call *liveCall) {
	if s.detach(call, false) {
		call.close()
	}
}

// beginHangup reserves upstream cleanup for one authenticated request. No
// registry lock is held during I/O and the sideband keeps its existing lease.
func (s *callStore) beginHangup(call *liveCall) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.entries[call.id]
	if entry == nil || entry.call != call || entry.hangingUp {
		return false
	}
	entry.hangingUp = true
	return true
}

func (s *callStore) finishHangup(call *liveCall, success bool) {
	s.mu.Lock()
	entry := s.entries[call.id]
	if entry == nil || entry.call != call {
		s.mu.Unlock()
		return
	}
	if !success && !entry.dropAfterHangup {
		select {
		case <-call.mediaDone:
			// The relay stopped before its asynchronous close callback ran.
		default:
			// A live session may be retried after rejection or cancellation.
			entry.hangingUp = false
			s.mu.Unlock()
			return
		}
	}
	delete(s.entries, call.id)
	s.mu.Unlock()
	closeCallEntry(entry)
}

// detach returns cleanup ownership. A failed delivery or lost media may
// trigger rollback, but must not cancel or duplicate an in-flight hangup.
func (s *callStore) detach(call *liveCall, rollback bool) bool {
	s.mu.Lock()
	entry := s.entries[call.id]
	if entry == nil || entry.call != call {
		s.mu.Unlock()
		return false
	}
	if rollback && entry.hangingUp {
		entry.dropAfterHangup = true
		s.mu.Unlock()
		return false
	}
	delete(s.entries, call.id)
	s.mu.Unlock()
	entry.timer.Stop()
	entry.stop()
	if rollback {
		call.control.stop()
		call.usage.finish()
	}
	return true
}

func (s *callStore) close() {
	s.mu.Lock()
	s.closed = true
	entries := s.entries
	s.entries = make(map[string]*callEntry)
	s.mu.Unlock()
	for _, entry := range entries {
		closeCallEntry(entry)
	}
}

func closeCallEntry(entry *callEntry) {
	entry.timer.Stop()
	entry.stop()
	entry.call.close()
}

func callIDFromLocation(location string) string {
	location = strings.TrimSpace(location)
	if callIDPattern.MatchString(location) {
		return location
	}
	parsed, errURL := url.Parse(location)
	if errURL != nil {
		return ""
	}
	if id := strings.TrimSpace(parsed.Query().Get("call_id")); callIDPattern.MatchString(id) {
		return id
	}
	parts := strings.Split(strings.Trim(parsed.Path, "/"), "/")
	if len(parts) < 2 || (parts[len(parts)-2] != "live" && parts[len(parts)-2] != "calls") {
		return ""
	}
	id := parts[len(parts)-1]
	if !callIDPattern.MatchString(id) {
		return ""
	}
	return id
}
