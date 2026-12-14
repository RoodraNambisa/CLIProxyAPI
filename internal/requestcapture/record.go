package requestcapture

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logpreview"
)

// Seed contains only metadata already available after client authentication.
type Seed struct {
	socketKey                                       [32]byte
	Method, Path, KeyID, RequestID, Protocol, Model string
	Turn                                            uint64
}

// SocketSeed holds a routing reference rather than a raw API key. The hex
// string needed for filtering is materialized only for an active key filter.
func SocketSeed(id, path, clientKey string) Seed {
	seed := Seed{RequestID: id, Path: path, Protocol: "WS", Method: http.MethodGet}
	if clientKey != "" {
		seed.socketKey = sha256.Sum256([]byte(clientKey))
	}
	return seed
}

// Record owns its own application-layer bytes. It never holds a request,
// transport, credential, Gin context, or a reference to a business buffer.
type Record struct {
	s             *Session
	id, requestID string
	// The membership fields are guarded by Session.mu.
	entry, completed *list.Element
	until            time.Time
	visible, matched bool

	mu                  sync.Mutex
	closed              atomic.Bool
	binding             uint64
	released            bool
	unregister          func()
	dead                bool
	info                Summary
	attempts            []*exchange
	parts               []*part
	events              []Event
	seq                 int64
	charge, content     int64
	lastMatch           bool
	mixedResponse       bool
	terminal            string
	clientIn, clientOut *part
	responseType        string
	primary             *exchange
	imageCalls          int
	resent              bool
}

const recordOverhead = 4096

func meta(v string) string {
	if len(v) > 512 {
		return "[omitted]"
	}
	return logpreview.Text(v, 256)
}

func (s *Session) Accepts(path, key string) bool {
	return s != nil && !s.claimedNext.Load() && s.paths.match(path) && s.keys.match(key) && s.store.Active() == s
}

func (s *Session) WantsRequestHeaders() bool { return s.wants(ClientRequest + ".headers") }
func (s *Session) NeedsKey() bool            { return len(s.keys) > 0 }
func (s *Session) NeedsModel() bool          { return len(s.clients) > 0 }
func (s *Session) late() bool                { return len(s.creds) > 0 || len(s.models) > 0 }

func (s *Session) Begin(seed Seed) *Record {
	if s != nil && s.NeedsKey() && seed.socketKey != [32]byte{} {
		seed.KeyID = hex.EncodeToString(seed.socketKey[:16])
	}
	if !s.Accepts(seed.Path, seed.KeyID) || !s.clients.match(seed.Model) {
		return nil
	}
	now := time.Now()
	if !now.Before(s.expires) {
		return nil
	}
	// Model names can require scrubbing. Keep it out of the shared admission lock.
	requestID, model := meta(seed.RequestID), meta(seed.Model)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead || !s.stopped.IsZero() || s.claimed != nil {
		return nil
	}
	if s.limits.InFlight > 0 && s.active >= s.limits.InFlight {
		s.dropped++
		s.version.Add(1)
		return nil
	}
	for !s.reserve(recordOverhead, true) {
		if s.finished.Len() == 0 {
			s.dropped++
			s.version.Add(1)
			return nil
		}
		s.removeLocked(s.finished.Front().Value.(*Record))
	}
	s.serial++
	id := strconv.FormatUint(s.serial, 10)
	if seed.Protocol == "" {
		seed.Protocol = "HTTP"
	}
	r := &Record{s: s, id: id, charge: recordOverhead, requestID: requestID}
	r.info = Summary{ID: id, RequestID: r.requestID, Started: now, Method: seed.Method, Path: seed.Path, Protocol: seed.Protocol, Turn: seed.Turn, Model: model, State: "pending"}
	s.byID[id] = r
	r.entry = s.order.PushFront(r)
	if r.requestID != "" {
		if s.byRequest[r.requestID] == nil {
			s.byRequest[r.requestID] = map[*Record]struct{}{}
		}
		s.byRequest[r.requestID][r] = struct{}{}
	}
	s.active++
	if !s.late() {
		s.matchLocked(r)
	}
	s.version.Add(1)
	return r
}

func (s *Session) matchLocked(r *Record) bool {
	if s.claimed != nil && s.claimed != r {
		return false
	}
	r.matched = true
	if s.outcome == "any" {
		r.visible = true
		if s.mode == "next" {
			s.claimed = r
			s.claimedNext.Store(true)
		}
	}
	return true
}

func (r *Record) live() bool {
	return r != nil && !r.closed.Load() && r.s.store.Active() == r.s && time.Now().Before(r.s.expires)
}

func (r *Record) Active() bool { return r.live() }

func (r *Record) Finish(status int, state string) {
	if !r.live() {
		return
	}
	s := r.s
	// A transport can still be closing the request body. Finish that record
	// without holding up unrelated admissions or storage reads.
	if !r.end(time.Now(), status, state) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead || s.byID[r.id] != r || r.completed != nil {
		return
	}
	if !r.matched || s.claimed != nil && s.claimed != r {
		s.removeLocked(r)
		return
	}
	now := time.Now()
	failed := r.info.State == "failed"
	attempts := r.info.Attempts
	if s.outcome == "failed" && !failed || s.outcome == "retried" && attempts <= max(1, r.imageCalls) && !r.resent {
		s.removeLocked(r)
		return
	}
	r.visible = true
	s.completeLocked(r, now)
	if s.mode == "next" {
		// Retain the winner only. All other candidates remain private.
		s.claimed = r
		s.stopLocked(now)
	} else {
		s.trimLocked()
	}
	s.version.Add(1)
}

func (r *Record) end(now time.Time, status int, state string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Swap(true) {
		return false
	}
	if state == "stopped" {
		r.cancelUnprocessed()
	}
	if status > 0 {
		r.info.Status = status
	}
	if state == "" {
		switch {
		case r.info.Status == 499:
			state = "cancelled"
		case r.info.Status >= 400:
			state = "failed"
		case r.terminal != "":
			state = r.terminal
		default:
			state = "completed"
		}
	}
	if state == "stopped" {
		r.gap("stopped")
	}
	r.info.State = state
	r.info.Duration = max(0, now.Sub(r.info.Started).Milliseconds())
	for _, p := range r.parts {
		if !p.done {
			// A short read or a stopped session cannot publish a partial document.
			if state == "stopped" || p != r.clientOut && (p != r.clientIn || r.info.Protocol != "Realtime") {
				p.omit("incomplete")
			}
			p.finish()
		}
	}
	if state == "completed" && r.clientOut != nil && (r.clientOut.terminal == "incomplete" || r.clientOut.terminal == "failed") {
		state = r.clientOut.terminal
		r.info.State = state
	}
	for _, e := range r.attempts {
		// A committed transport status can precede a terminal application failure.
		if e == r.primary && e.attempt.Error == "" && (state == "failed" || state == "incomplete" || state == "cancelled") && e.attempt.Status > 0 && e.attempt.Status < 400 {
			e.terminal = state
			if e.ended {
				e.attempt.Outcome = state
			}
		}
		e.endLocked(now, "")
	}
	r.detachRelease()
	return true
}

func (r *Record) dispose() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed.Store(true)
	if r.unregister != nil {
		r.unregister()
		r.unregister = nil
	}
	r.dead = true
	// Queued descriptors may outlive this record. Drop all content references
	// now. The worker retains a separate reservation for its current packet.
	for _, p := range r.parts {
		p.raw = nil
		r.s.returnQueue(p.pendingCount, p.pendingBytes)
		p.pendingCount, p.pendingBytes = 0, 0
		p.head = nil
		p.tail = nil
		p.blocks = nil
	}
	r.parts = nil
	r.events = nil
	r.attempts = nil
	r.s.release(r.charge)
	r.charge = 0
}

func (r *Record) gap(reason string) {
	if !r.info.Truncated {
		r.info.Truncated = true
		r.info.Reason = reason
		r.s.truncated.Add(1)
		r.s.version.Add(1)
	}
}

func (r *Record) reserve(n int64, meta bool) bool {
	if !r.s.reserve(n, meta) {
		r.gap("memory_limit")
		return false
	}
	r.charge += n
	return true
}

func (r *Record) free(n int64) {
	r.charge -= n
	r.s.release(n)
}

// Allocate the byte allowance once across all directions and all attempts.
func (r *Record) allowance(n int) bool {
	if lim := int64(r.s.limits.RecordKiB) << 10; lim > 0 && int64(n) > lim-r.content {
		return false
	}
	r.content += int64(n)
	return true
}

func (r *Record) ClientRequest(h http.Header, body []byte) {
	if !r.live() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return
	}
	r.headers(ClientRequest, 0, h)
	typ := h.Get("Content-Type")
	if r.info.Protocol == "WS" || r.info.Protocol == "Realtime" {
		typ = "application/websocket"
	}
	p := r.newPart(ClientRequest, 0, typ)
	r.clientIn = p
	if p == nil {
		return
	}
	if r.s.late() && len(body) > 64<<10 {
		p.info.Observed = int64(len(body))
		p.omit("before_match")
	} else {
		p.write(body)
	}
	if r.info.Protocol != "Realtime" {
		p.finish()
	}
}

// IncludeResult records the source of one successful contribution before
// image results are combined. Header and body attribution cannot be split
// once multiple credentials have contributed to a single client response.
func (r *Record) IncludeResult() {
	if !r.live() || !r.s.late() {
		return
	}
	r.mu.Lock()
	if !r.closed.Load() && !r.lastMatch {
		r.mixedResponse = true
		if r.clientOut != nil {
			r.clientOut.omit("other_attempt")
		}
	}
	r.mu.Unlock()
}

func (r *Record) ClientStart(h http.Header, status int) {
	if !r.live() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return
	}
	r.info.Status = status
	typ := h.Get("Content-Type")
	if strings.HasPrefix(strings.ToLower(typ), "text/event-stream") {
		r.info.State = "streaming"
		r.info.Protocol = "SSE"
	}
	if r.info.Protocol == "WS" || r.info.Protocol == "Realtime" {
		typ = "application/websocket"
		r.info.State = "streaming"
	}
	r.responseType = strings.Clone(typ[:min(len(typ), 128)])
	if !r.s.late() || r.lastMatch && !r.mixedResponse {
		r.headers(ClientResponse, 0, h)
		r.clientOut = r.newPart(ClientResponse, 0, typ)
	}
	r.s.version.Add(1)
}

func (r *Record) ClientWrite(data []byte) {
	if !r.live() || len(data) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return
	}
	if r.s.late() {
		// Keepalives commit the headers before the final credential is known.
		// Never attribute later bytes to the credential selected at header time.
		if r.mixedResponse {
			if r.clientOut == nil {
				r.clientOut = r.newPart(ClientResponse, 0, r.responseType)
			}
			r.clientOut.missing(len(data), "other_attempt")
			if r.s.wants(ClientResponse + ".headers") {
				r.gap("other_attempt")
			}
			return
		}
		if !r.lastMatch {
			if r.clientOut != nil {
				r.clientOut.missing(len(data), "other_attempt")
			}
			return
		}
		if r.clientOut == nil {
			r.clientOut = r.newPart(ClientResponse, 0, r.responseType)
		}
	}
	if r.clientOut != nil {
		r.clientOut.write(data)
	}
}

func (r *Record) Terminal(state string) {
	if !r.live() {
		return
	}
	r.mu.Lock()
	if !r.closed.Load() && r.terminal != "failed" && (state == "failed" || state == "incomplete" || state == "cancelled") {
		r.terminal = state
	}
	r.mu.Unlock()
}

func (r *Record) ClientShortWrite() {
	if !r.live() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed.Load() {
		return
	}
	if r.clientOut != nil {
		r.clientOut.omit("short_write")
	}
	r.gap("short_write")
	r.terminal = "cancelled"
}
