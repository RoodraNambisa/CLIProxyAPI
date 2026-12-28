package live

import (
	"context"
	"crypto/sha256"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	log "github.com/sirupsen/logrus"
)

const (
	maxSessionResponses = 8192
	maxPendingUsage     = 8
	usageReorderWindow  = 500 * time.Millisecond
)

// A call may outlive its signaling request and have several successive
// sidebands. All of them and the upstream data channel share this state.
type sessionUsage struct {
	manager        *usage.Manager
	ctx            context.Context
	base           usage.Record
	delegation     *delegationModel
	project, video bool
	realtime       bool
	dataChannel    bool
	rtc            webRTCUsage
	dual           atomic.Bool
	closed         atomic.Bool // Trusted terminal event, independent of metering and publication.

	mu                         sync.Mutex
	responses                  map[responseKey]time.Time
	unresolvedError            string
	backendAtStart             map[responseKey]string
	events                     usageEventWindow
	pending                    []usage.Record
	duration                   liveDuration
	speech                     *speechUsage
	deferred                   *deferredDuration
	pausedAt                   time.Time
	standby, observedStandby   time.Duration
	started, settled           bool
	primary, finished, dropped bool
}

type deferredDuration struct {
	timer    *time.Timer
	at       time.Time
	complete bool
}

type responseKey struct {
	id        [sha256.Size]byte
	delegated bool
}

func (h *Handler) newSessionUsage(ctx context.Context, selected *auth.Auth, model string, transport usage.Transport, project bool) *sessionUsage {
	lifetime := usage.WithManager(context.Background(), h.usageManager)
	if meta, ok := usage.RequestMetadataFromContext(ctx); ok {
		lifetime = usage.WithRequestMetadata(lifetime, meta)
	}
	identity := selected.LogIdentity()
	source := identity.Name
	if kind, value := selected.AccountInfo(); kind == "oauth" && value != "" {
		source = value
	}
	return &sessionUsage{
		manager: h.usageManager,
		ctx:     lifetime,
		project: project,
		base: usage.Record{
			Provider: selected.ExecutionProvider(), Model: model, AuthID: selected.ID, AuthIndex: identity.Index, Source: source,
			APIKey: helps.APIKeyFromContext(ctx), RequestID: logging.GetRequestID(ctx), CorrelationIDs: usage.CorrelationFromContext(ctx),
			RequestedAt: time.Now(), Stream: true, UpstreamTransport: transport,
			CredentialSelected: true, UpstreamCommitted: true,
		},
	}
}

func (s *sessionUsage) observe(data []byte) {
	if s == nil {
		return
	}
	if s.speech != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.finished {
			s.speech.observe(data)
			s.unresolvedError = s.speech.failure
			if s.speech.closed {
				s.closed.Store(true)
			}
		}
		return
	}
	if e, ok := parseUsageEvent(data); ok {
		s.apply(e, time.Now())
	}
}

func (s *sessionUsage) upstreamClosed() bool {
	return s != nil && s.closed.Load()
}

func (s *sessionUsage) apply(e usageEvent, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished || s.events.duplicate(e.eventID) {
		return
	}
	s.flush()
	switch e.kind {
	case "error":
		s.unresolvedError = e.failure
	case "session.started", "session.updated":
		s.unresolvedError = ""
		if s.project {
			s.delegation.confirm(e.backend)
		}
		if e.kind == "session.updated" {
			return
		}
		if e.detail.ResponseModel != "" {
			s.base.ResponseModel = e.detail.ResponseModel
		}
		if !s.started && e.standby {
			s.pausedAt = now
		}
		s.started = true
	case "session.paused":
		if s.pausedAt.IsZero() {
			s.pausedAt = now
		}
	case "session.resumed":
		s.started = true
		if !s.pausedAt.IsZero() {
			s.standby += now.Sub(s.pausedAt)
			s.pausedAt = time.Time{}
		}
	case "session.usage.updated", "session.closed":
		final := e.kind == "session.closed"
		if final {
			s.closed.Store(true)
		}
		// Direct token usage and voice duration are alternative meters.
		// An auxiliary delegated response never claims the primary meter.
		if s.primary || s.deferred != nil {
			return
		}
		if e.detail.ResponseModel != "" {
			s.base.ResponseModel = e.detail.ResponseModel
		}
		d := e.duration
		if !final && d.seconds != nil && s.duration.seconds != nil && *d.seconds < *s.duration.seconds {
			return // A delayed copy of an older snapshot on the other channel.
		}
		if d != (liveDuration{}) {
			s.duration.overlay(d)
			// Freeze the estimate at the snapshot, not at a later expiry.
			s.observedStandby = s.standby
			if !s.pausedAt.IsZero() {
				s.observedStandby += max(0, now.Sub(s.pausedAt))
			}
		}
		if final && s.duration != (liveDuration{}) {
			complete := d.seconds != nil || (d.active != nil && d.standby != nil)
			if (s.video || s.duration.video != nil) && d.video == nil {
				complete = false
			}
			if !s.dual.Load() {
				s.settleDuration(now, complete)
				return
			}
			// Freeze the terminal snapshot and its timestamp. Duplicate closes
			// cannot extend the window or replace it with a stale update.
			s.deferred = &deferredDuration{at: now, complete: complete}
			s.deferred.timer = time.AfterFunc(usageReorderWindow, func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				s.resolveDuration()
			})
		}
	default:
		s.response(e, now)
	}
}

// A zero timestamp marks a published response. Keep the digest for the whole
// call, so a replay after rejoining cannot bill an earlier response again.
func (s *sessionUsage) response(e usageEvent, now time.Time) {
	if s.settled && !e.delegated {
		return
	}
	key := responseKey{e.id, e.delegated}
	start, found := s.responses[key]
	if found && start.IsZero() {
		return
	}
	if !found {
		if len(s.responses) >= maxSessionResponses {
			s.dropped = true
			return
		}
		if s.responses == nil {
			s.responses = make(map[responseKey]time.Time)
		}
		start = now
		s.responses[key] = start
		if model := s.delegation.current(); e.delegated && model != "" {
			if s.backendAtStart == nil {
				s.backendAtStart = make(map[responseKey]string)
			}
			s.backendAtStart[key] = model
		}
	}
	if !e.delegated && e.kind != "response.created" {
		s.unresolvedError = e.failure
	}
	if e.kind == "response.created" || e.status == "unknown" {
		// Wait for another channel to supply the usage before declaring a gap.
		return
	}
	r := s.base
	r.Detail, r.ResponseModel = e.detail, e.detail.ResponseModel
	if e.failure != "" {
		rejectUsage(&r, e.failure)
	}
	if e.delegated {
		// Backend Responses use ordinary token accounting, separately from
		// the Live duration and without owning a second client request.
		r.Model = e.detail.ResponseModel
		if r.Model == "" {
			r.Model = s.backendAtStart[key]
			if r.Model == "" {
				r.Model = s.delegation.current()
			}
		}
		r.Auxiliary = true
	} else {
		r.Media = &usage.MediaUsage{Kind: "realtime", Status: e.status, Project: s.project}
	}
	r.RequestedAt = start
	if s.publish(r, now) {
		s.responses[key] = time.Time{}
		delete(s.backendAtStart, key)
		if !e.delegated {
			s.resolveDuration()
		}
	}
}

// The timer, a real token report and call teardown share one decision under
// mu. The first non-delegated report wins, even if queued under backpressure.
func (s *sessionUsage) resolveDuration() {
	d := s.deferred
	if d == nil {
		return
	}
	s.deferred = nil
	d.timer.Stop()
	if !s.primary {
		s.flush()
		s.settleDuration(d.at, d.complete)
	}
}

func (s *sessionUsage) publish(r usage.Record, now time.Time) bool {
	// An upgraded socket can still be rejected by the first protocol event.
	// A later accepted command supersedes a recoverable validation error.
	if r.Media != nil && r.Media.Status == "unknown" && s.unresolvedError != "" {
		rejectUsage(&r, s.unresolvedError)
	}
	if r.Media != nil && s.rtc.mode != "" {
		s.rtc.annotate(r.Media, s.closed.Load())
	}
	r.Latency = now.Sub(r.RequestedAt)
	r.Auxiliary = r.Auxiliary || s.primary
	if len(s.pending) != 0 || !s.manager.TryPublish(s.ctx, r) {
		if len(s.pending) == maxPendingUsage {
			s.dropped = true
			return false
		}
		s.pending = append(s.pending, r)
	}
	if !r.Auxiliary {
		s.primary = true
	}
	return true
}

// Retry short bursts of queue pressure on the next metering event or close.
// No per-message goroutines, network calls, or waiting for a usage consumer.
func (s *sessionUsage) flush() {
	for len(s.pending) > 0 && s.manager.TryPublish(s.ctx, s.pending[0]) {
		s.pending[0] = usage.Record{}
		s.pending = s.pending[1:]
	}
}

// finish belongs to the call, never to a detachable sideband. A snapshot
// without session.closed is a lower bound. No events means unknown usage.
func (s *sessionUsage) finish() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished {
		return
	}
	s.finished = true
	s.flush()
	s.resolveDuration()
	now := time.Now()
	if s.speech != nil {
		r := s.base
		r.Detail = s.speech.tokens
		r.Media = s.speech.media()
		r.Media.Project = s.project
		s.publish(r, now)
	}
	if !s.primary && s.duration != (liveDuration{}) {
		s.settleDuration(now, false)
	}
	if !s.settled {
		for key, start := range s.responses {
			if key.delegated || start.IsZero() {
				continue
			}
			r := s.base
			r.RequestedAt = start
			r.Media = &usage.MediaUsage{Kind: "realtime", Status: "unknown", Project: s.project}
			s.publish(r, now)
			break // A single gap marker is enough, regardless of outstanding IDs.
		}
	}
	if !s.primary {
		r := s.base
		kind := "live"
		if s.realtime || !s.project && r.UpstreamTransport == usage.TransportWebSocket {
			kind = "realtime"
		}
		r.Media = &usage.MediaUsage{Kind: kind, Status: "unknown", Project: s.project}
		s.publish(r, now)
	}
	if s.dropped || len(s.pending) > 0 {
		log.Warn("codex live: usage queue or session tracking limit reached")
	}
	s.pending, s.responses, s.backendAtStart = nil, nil, nil
	s.base = usage.Record{}
}

func (d *liveDuration) overlay(next liveDuration) {
	if next.seconds != nil || (next.active != nil && next.standby != nil) {
		d.seconds = next.seconds
	}
	if next.active != nil || next.standby != nil {
		d.active, d.standby = next.active, next.standby
	}
	if next.video != nil {
		d.video = next.video
	}
}

func (s *sessionUsage) settleDuration(now time.Time, complete bool) {
	d := s.duration
	m := &usage.MediaUsage{Kind: "live", Status: "reported", Project: s.project}
	if d.seconds != nil {
		m.Seconds = *d.seconds
	} else {
		if d.active != nil {
			m.Seconds += *d.active
		}
		if d.standby != nil {
			m.Seconds += *d.standby
		}
	}
	switch {
	case d.standby != nil:
		m.StandbySeconds = min(*d.standby, m.Seconds)
	case d.active != nil:
		m.StandbySeconds = max(0, m.Seconds-*d.active)
	case s.observedStandby > 0:
		m.StandbySeconds = min(s.observedStandby.Seconds(), m.Seconds)
		m.Status = "estimated"
	}
	m.ActiveSeconds = m.Seconds - m.StandbySeconds
	if d.video != nil {
		m.VideoSeconds = min(*d.video, m.ActiveSeconds)
	}
	// The total includes standby. Allow rounding noise from millisecond conversion.
	conflict := d.seconds != nil && d.active != nil && d.standby != nil &&
		math.Abs(*d.active+*d.standby-*d.seconds) > 1e-6
	if !complete || conflict || (d.video != nil && *d.video > m.ActiveSeconds) ||
		(d.standby != nil && *d.standby > m.Seconds) || (d.active != nil && *d.active > m.Seconds) {
		m.Status = "partial"
	}
	r := s.base
	r.Media = m
	s.settled = s.publish(r, now)
}

func (s *sessionUsage) markFailed() {
	s.mu.Lock()
	s.base.Failed = true
	s.mu.Unlock()
}

func (s *sessionUsage) target(raw string) {
	s.base.UpstreamTarget = core.UpstreamTarget(raw)
}
