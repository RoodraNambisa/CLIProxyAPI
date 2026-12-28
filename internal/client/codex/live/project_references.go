package live

import (
	"context"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// A pure direct call must not consume a relay slot or keep an executor lease
// after signaling. Its opaque ID is hashed, and reattachment must reacquire
// the same installed credential. Never retain an offer or a project secret.
type projectReference struct {
	key              string
	owner            callOwner
	authID, instance string
	project          *projectCall
	meter            *sessionUsage
	claimed          bool
	timer            *time.Timer
	expires          time.Time
}
type projectReferences struct {
	mu     sync.Mutex
	items  map[string]*projectReference
	closed bool
}

func newProjectReference(id string, owner callOwner, lease *auth.CodexLiveLease, p *projectCall) *projectReference {
	a := lease.CloneAuth()
	return &projectReference{key: liveSessionKey(id), owner: owner, authID: a.ID, instance: a.RuntimeInstanceID(), project: p}
}
func (s *projectReferences) put(ref *projectReference, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || ref == nil || ref.owner == (callOwner{}) || ref.instance == "" || s.items[ref.key] != nil || len(s.items) >= maxStoredCalls {
		return errCallIDConflict
	}
	if s.items == nil {
		s.items = make(map[string]*projectReference)
	}
	s.items[ref.key] = ref
	ref.expires = time.Now().Add(ttl)
	ref.timer = time.AfterFunc(ttl, func() { s.remove(ref) })
	return nil
}
func (s *projectReferences) remove(ref *projectReference) {
	s.mu.Lock()
	if ref == nil || s.items[ref.key] != ref {
		s.mu.Unlock()
		return
	}
	delete(s.items, ref.key)
	ref.timer.Stop()
	s.mu.Unlock()
	ref.meter.finish()
}
func (s *projectReferences) claim(key string, owner callOwner) (*projectReference, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ref := s.items[key]
	if ref == nil || ref.owner != owner {
		return nil, false
	}
	if ref.claimed {
		return nil, true
	}
	if !time.Now().Before(ref.expires) || !ref.timer.Stop() {
		return nil, false
	}
	ref.claimed = true
	return ref, false
}
func (s *projectReferences) release(ref *projectReference) {
	if ref.meter.upstreamClosed() {
		s.remove(ref)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.items[ref.key] == ref {
		ref.claimed = false
		ref.expires = time.Now().Add(callSessionLifetime)
		ref.timer.Reset(callSessionLifetime)
	}
}
func (s *projectReferences) close() {
	s.mu.Lock()
	s.closed = true
	items := s.items
	s.items = nil
	s.mu.Unlock()
	for _, ref := range items {
		ref.timer.Stop()
		ref.meter.finish()
	}
}
func (ref *projectReference) request() auth.ProjectMediaRequest {
	return auth.ProjectMediaRequest{Model: ref.project.model, Delegation: ref.project.delegation.current(), AuthID: ref.authID, Instance: ref.instance}
}

func (h *Handler) claimProject(c *gin.Context, ctx context.Context, id string, owner callOwner) (*liveCall, func(), *projectFailure) {
	key := liveSessionKey(id)
	call, busy := h.liveSessions.claim(key, owner)
	if call != nil {
		return call, func() { h.liveSessions.release(call) }, nil
	}
	if !busy {
		var ref *projectReference
		ref, busy = h.directProjects.claim(key, owner)
		if ref != nil {
			lease, err := h.acquireProjectMedia(c, ctx, ref.request())
			if err != nil {
				h.directProjects.release(ref)
				return nil, nil, err
			}
			call := &liveCall{lease: lease, owner: owner, project: ref.project, usage: ref.meter, id: key}
			h.bindProject(call)
			return call, func() { lease.Close(); h.directProjects.release(ref) }, nil
		}
	}
	if busy {
		return nil, nil, &projectFailure{status: 409, code: "live_session_busy", message: "The Live sideband is already in use"}
	}
	return nil, nil, &projectFailure{status: 404, code: "live_session_not_found", message: "Live session not found"}
}

func (s *projectReferences) available() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && len(s.items) < maxStoredCalls
}

// A project session has a single upstream identity across the WebSocket,
// direct WebRTC, managed media and archive registries. Reserve that identity
// before attaching a control connection or publishing any reference. The
// caller owns the reservation and releases it even on setup failure.
func (h *Handler) holdProjectID(key string, slot *callReservation) (release func(), ok bool) {
	if slot == nil {
		if !h.liveSessions.holdFreeID(key) {
			return nil, false
		}
		release = func() { h.liveSessions.releaseHeldID(key) }
	} else {
		if !slot.holdID(key) {
			return nil, false
		}
		// The existing reservation is released or published by its owner.
		release = func() {}
	}
	if h.directProjects.contains(key) || h.archive.contains(key) {
		release()
		return nil, false
	}
	return release, true
}

func (s *projectReferences) contains(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.items[key] != nil
}
