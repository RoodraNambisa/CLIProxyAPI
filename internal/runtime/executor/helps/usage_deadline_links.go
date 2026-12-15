package helps

import (
	"crypto/sha256"
	"encoding/binary"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// ResponseDeadlines belongs to one HTTP executor. Zero-valued entries only
// disambiguate reused IDs. Keys contain no retrievable tokens or raw IDs.
type ResponseDeadlines struct {
	mu         sync.Mutex
	links      map[deadlineKey]responseCutoff
	order      []deadlineKey
	next       int
	generation uint64

	// Duplicate checks on ordinary responses must not evict confirmed chains.
	ordinary      map[deadlineKey]struct{}
	ordinaryOrder []deadlineKey
	ordinaryNext  int
}

const maxResponseDeadlines = 1024

type deadlineHash = [sha256.Size]byte
type deadlineKey struct{ scope, id deadlineHash }
type responseCutoff struct {
	at         int64
	generation uint64
}

// Before the first response envelope, digest holds the non-reversible
// request scope for duplicate detection. Once cache has been consumed it
// holds the response ID instead. Ordinary responses need no chain object.
type httpResponseIdentity struct {
	cache  *ResponseDeadlines
	digest deadlineHash
}

func (h httpResponseIdentity) hasID() bool {
	return h.cache == nil && h.digest != (deadlineHash{})
}

// Called once per unlinked request when its response ID is known. Even a
// response that later fails makes this ID unsafe as another response's parent.
func (c *ResponseDeadlines) observeOrdinary(key deadlineKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, found := c.links[key]; found {
		c.links[key] = responseCutoff{}
		return
	}
	if _, seen := c.ordinary[key]; seen {
		return
	}
	if c.ordinary == nil {
		c.ordinary = make(map[deadlineKey]struct{})
	}
	if len(c.ordinaryOrder) < maxResponseDeadlines {
		c.ordinaryOrder = append(c.ordinaryOrder, key)
	} else {
		delete(c.ordinary, c.ordinaryOrder[c.ordinaryNext])
		c.ordinaryOrder[c.ordinaryNext] = key
		c.ordinaryNext = (c.ordinaryNext + 1) % maxResponseDeadlines
	}
	c.ordinary[key] = struct{}{}
}

type responseDeadlineLink struct {
	cache             *ResponseDeadlines
	scope, parent, id deadlineHash
	parentGeneration  uint64
	reportedParent    deadlineHash

	// A named output item can arrive before the first response envelope.
	// Stage only its cutoff until the envelope establishes its owner.
	pendingID deadlineHash
	pendingAt int64
	sequence  uint64

	// The connection serializes its history. Keep only the request's original
	// effort so a later contradiction can undo a provisional WS inheritance.
	turns                           *CodexUsageTurns
	originalEffort                  string
	pendingReason                   usage.DeadlineReason
	parentSeen, invalid, remembered bool
}

func deadlineID(value string) deadlineHash {
	if len(value) == 0 || len(value) > 512 || strings.TrimSpace(value) != value || strings.ContainsAny(value, "\r\n\x00") {
		return deadlineHash{}
	}
	return sha256.Sum256([]byte(value))
}

// An escaped byte can occupy six JSON bytes. Reject oversized values before
// decoding them. The returned string is borrowed only within the observer.
func deadlineString(raw []byte) string {
	if len(raw) > 6*512+2 {
		return ""
	}
	return codexUsageString(raw)
}

func deadlineScope(values ...string) (out deadlineHash) {
	h := sha256.New()
	var n [8]byte
	for _, value := range values {
		binary.LittleEndian.PutUint64(n[:], uint64(len(value)))
		h.Write(n[:])
		h.Write([]byte(value))
	}
	h.Sum(out[:0])
	return
}

func (r *UsageReporter) canLinkHTTP() bool {
	return (r.upstreamTransport == usage.TransportSSE || r.upstreamTransport == usage.TransportHTTP) &&
		r.correlation.SessionID != "" && r.authID != "" && r.apiKey != ""
}

func (r *UsageReporter) prepareDeadlineLink(s codexEfforts) {
	r.link = nil
	if !r.canLinkHTTP() || !s.activated && !s.renewal && s.parent == (deadlineHash{}) {
		return
	}
	// A baseline without a deadline or a verified parent is never confirmation.
	r.link = &responseDeadlineLink{}
	if r.permitsDeadlineContinuation() {
		r.link.parent = s.parent
	}
}

// BindResponseDeadlines is called after the final URL and headers are known.
// An account change, key rotation or a different client session breaks the link.
func (r *UsageReporter) BindResponseDeadlines(req *http.Request, cache *ResponseDeadlines) {
	r.httpIdentity = httpResponseIdentity{}
	if r.link != nil {
		r.link.cache = nil
	}
	if !r.canLinkHTTP() || req == nil || req.URL == nil || cache == nil {
		return
	}
	// A directly populated Header can contain noncanonical or repeated keys.
	// Bind only when each credential has a single unambiguous wire value.
	var auth, key, account string
	for name, values := range req.Header {
		var field *string
		switch {
		case strings.EqualFold(name, "Authorization"):
			field = &auth
		case strings.EqualFold(name, "X-Api-Key"):
			field = &key
		case strings.EqualFold(name, "ChatGPT-Account-ID"):
			field = &account
		default:
			continue
		}
		if len(values) != 1 || values[0] == "" || *field != "" {
			return
		}
		*field = values[0]
	}
	scope := deadlineScope(r.provider, r.authID, r.authIndex, r.apiKey, r.model, r.correlation.SessionID,
		req.URL.Scheme, req.URL.Host, req.URL.Path, auth, key, account)
	if r.link == nil {
		r.httpIdentity = httpResponseIdentity{cache: cache, digest: scope}
		return
	}
	r.link.cache = cache
	r.link.scope = scope
	if r.link.parent != (deadlineHash{}) {
		// A parent that first appears while the request is in flight cannot
		// identify this continuation. Verify the same entry again at settlement.
		cache.mu.Lock()
		r.link.parentGeneration = cache.links[deadlineKey{r.link.scope, r.link.parent}].generation
		cache.mu.Unlock()
	}
}

func (r *UsageReporter) deadlineLink() *responseDeadlineLink {
	if r.link == nil {
		if h := r.httpIdentity; h.cache != nil {
			// An output item preceded the envelope. Never treat the scope as its ID.
			r.link = &responseDeadlineLink{cache: h.cache, scope: h.digest, invalid: true}
			r.httpIdentity = httpResponseIdentity{}
		} else {
			r.link = &responseDeadlineLink{id: h.digest}
		}
	}
	return r.link
}

func (l *responseDeadlineLink) contradictsParent() bool {
	return l.parent != (deadlineHash{}) && (l.parent == l.id || l.parentSeen && l.reportedParent != l.parent)
}

func (r *UsageReporter) acceptDeadlineItem(m *codexUsageFrame, e *usage.ExecutionInfo) bool {
	if e.DeadlineAt == 0 {
		return true
	}
	l := r.deadlineLink()
	var id deadlineHash
	if m.id != nil || m.eventID != nil {
		_, id = m.responseID()
		if m.ambiguous || l.id != (deadlineHash{}) && l.id != id {
			return false
		}
		if l.pendingAt != 0 && l.pendingID != id {
			l.sequence = 0
		}
	}
	if m.sequence != 0 {
		if m.sequence <= l.sequence {
			return false
		}
		l.sequence = m.sequence
	}
	if id != (deadlineHash{}) && l.id == (deadlineHash{}) {
		l.pendingID, l.pendingAt, l.pendingReason = id, e.DeadlineAt, e.DeadlineReason
		return false
	}
	l.pendingAt = 0
	return true
}

// Called under the reporter lock, before either publication or Remember.
// A missing parent is allowed. An explicit null or a conflicting ID is sticky,
// even if a later frame omits the field or a steer is accepted late.
func (r *UsageReporter) observeDeadlineIdentity(m *codexUsageFrame, e *usage.ExecutionInfo) {
	if e.Status != usage.StatusUnset {
		// An early ID alone cannot establish the terminal response's identity.
		if m.id == nil && r.link != nil {
			r.link.cache = nil
		}
		if r.upstreamTransport == usage.TransportWebSocket && (m.id == nil || !canContinueTurn(e.Status, m.steered)) {
			r.deadlineLink().invalid = true
			r.discardTurnInheritance()
		}
	}
	if !m.hasIdentity() {
		return
	}
	// Most HTTP streams have no parent. Remember just the envelope owner
	// until an item needs correlation. WS steers can claim a parent late.
	if r.link == nil && r.upstreamTransport != usage.TransportWebSocket && !m.ambiguous {
		if m.id == nil && m.eventID == nil {
			return
		}
		_, id := m.responseID()
		if h := &r.httpIdentity; !m.ambiguous && (!h.hasID() || h.digest == id) {
			if h.cache != nil {
				h.cache.observeOrdinary(deadlineKey{scope: h.digest, id: id})
				h.cache = nil
			}
			h.digest = id
			return
		}
	}
	l := r.deadlineLink()
	if m.parent != nil {
		parent := deadlineID(deadlineString(m.parent))
		if l.parentSeen && parent != l.reportedParent {
			l.invalid = true
		}
		l.reportedParent, l.parentSeen = parent, true
	}
	if m.id != nil || m.eventID != nil {
		value, id := m.responseID()
		if l.id != (deadlineHash{}) && l.id != id {
			m.ambiguous = true
		}
		l.id = id
		if l.turns != nil {
			if _, duplicate := l.turns.links[value]; duplicate {
				l.invalid = true
			}
		}
		if l.pendingAt != 0 {
			if l.pendingID != id {
				l.sequence = 0
			} else if e.DeadlineAt == 0 {
				e.DeadlineAt, e.DeadlineReason, e.ResponsePersistent = l.pendingAt, l.pendingReason, true
			}
			l.pendingAt = 0
		}
	}
	if m.ambiguous {
		// Do not attribute earlier response evidence to a different terminal.
		r.responseExecution = usage.ExecutionInfo{Status: r.responseExecution.Status, IncompleteReason: r.responseExecution.IncompleteReason}
		r.responseProtocol = usage.PersistentUnset
		e.ResponseEffort, e.ResponsePersistent, m.public = usage.EffortUnset, false, false
		e.DeadlineAt, e.DeadlineReason = 0, usage.DeadlineUnset
		l.invalid = true
	}
	if l.invalid || l.contradictsParent() {
		l.invalid = true
		r.discardTurnInheritance()
	}
}

func (l *responseDeadlineLink) settle(e *usage.ExecutionInfo, at time.Time) {
	if l.cache == nil || l.id == (deadlineHash{}) || e.Status == usage.StatusUnset {
		return
	}
	c := l.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	key := deadlineKey{l.scope, l.id}
	if _, duplicate := c.links[key]; duplicate {
		// An ambiguous identifier must not be handed to another continuation.
		c.links[key] = responseCutoff{}
		return
	}
	if _, duplicate := c.ordinary[key]; duplicate {
		// Keep the veto in the confirmed window too, so a subsequent burst
		// of ordinary traffic cannot make this conflicting ID eligible.
		l.invalid = true
	}
	var cutoff responseCutoff
	if e.Status == usage.StatusCompleted && !l.invalid && l.id != l.parent {
		if l.parentGeneration != 0 {
			previous := c.links[deadlineKey{l.scope, l.parent}]
			if previous.generation == l.parentGeneration {
				applyLinkedDeadline(e, previous.at, at)
			}
		}
		if e.DeadlineAt > 0 && e.DeadlineAt > at.Unix() {
			c.generation++
			cutoff = responseCutoff{at: e.DeadlineAt, generation: c.generation}
		}
	}
	if c.links == nil {
		c.links = make(map[deadlineKey]responseCutoff)
	}
	if len(c.order) < maxResponseDeadlines {
		c.order = append(c.order, key)
	} else {
		delete(c.links, c.order[c.next])
		c.order[c.next] = key
		c.next = (c.next + 1) % maxResponseDeadlines
	}
	c.links[key] = cutoff
}

func applyLinkedDeadline(e *usage.ExecutionInfo, previous int64, at time.Time) {
	if previous <= 0 || previous <= at.Unix() {
		return
	}
	if e.DeadlineAt == 0 || e.DeadlineReason == usage.DeadlineUpdated && previous == e.DeadlineAt {
		e.DeadlineAt, e.DeadlineReason = previous, usage.DeadlineInherited
	}
}

func (r *UsageReporter) permitsDeadlineContinuation() bool {
	return !r.newUserTurn && (r.effort == "" || r.effort == "disabled" || r.effort == "persistent") &&
		r.execution.Transform != usage.TransformPayload && r.execution.Transform != usage.TransformSuffix &&
		r.persistent.Outbound != usage.PersistentConflict
}
