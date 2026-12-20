package executor

import (
	"slices"
	"strings"
	"unsafe"

	"github.com/tidwall/gjson"
)

// NewSteerSuccessors shares the connection's immutable ID snapshot. The
// reader and writer advance their own chains, potentially at different times.
func (t *WebsocketTurn) NewSteerSuccessors() SteerSuccessors {
	if t == nil || !t.Steering || t.ConnectionChanged() {
		return SteerSuccessors{}
	}
	return SteerSuccessors{delivered: t.PreviousTerminalIDs}
}

// MatchesInitialSuccessor checks the opening control independently of the
// current reader position. Later successors have their own parents.
func (t *WebsocketTurn) MatchesInitialSuccessor(payload []byte, id string) bool {
	if t == nil || len(t.InitialSteer) == 0 {
		return true
	}
	return validSteerSuccessor(payload, id, gjson.GetBytes(t.InitialSteer, "previous_response_id").Str)
}

func validSteerSuccessor(payload []byte, id, parent string) bool {
	return strings.TrimSpace(id) != "" && id != parent && matchesSteerParent(payload, parent)
}

func matchesSteerParent(payload []byte, parent string) bool {
	_, matches := steerParentReference(payload, parent)
	return matches
}

// A missing reference permits a fresh ID, but cannot disambiguate a reused
// one. Conflicting references are never evidence for either parent.
func steerParentReference(payload []byte, parent string) (explicit, matches bool) {
	return checkSteerParent(payload, steerHistoryKey(parent))
}

func checkSteerParent(payload []byte, parent steerHistoryID) (explicit, matches bool) {
	for _, path := range [...]string{"response.previous_response_id", "previous_response_id"} {
		ref := gjson.GetBytes(payload, path)
		if ref.Type == gjson.Null {
			continue
		}
		if ref.Type != gjson.String || ref.Str == "" || steerHistoryKey(ref.Str) != parent {
			return false, false
		}
		explicit = true
	}
	return explicit, true
}

// SteerSuccessors tracks creations in wire order, independently for the
// upstream reader and downstream writer. A creation is not terminal evidence.
type SteerSuccessors struct {
	delivered []string
	ancestors []steerHistoryID
	pending   *pendingSteerBody
}

type pendingSteerBody struct {
	id        steerHistoryID
	linked    steerHistoryID // Explicit parent evidence for a reused ID, not a control target.
	announced bool           // A compatible unnamed creation was seen for this child.
	blocked   bool           // The most recent creation was unrelated or a replay.
}

// AwaitingID reports a creation that has not established a new control target.
func (s *SteerSuccessors) AwaitingID() bool { return s.pending != nil }

// BodyConflicts is used to discard tentative items when a named creation
// establishes a different child. A body hint cannot veto that creation.
func (s *SteerSuccessors) BodyConflicts(id string) bool {
	return s.pending != nil && s.pending.id.value != "" && s.pending.id != steerHistoryKey(id)
}

func (s *SteerSuccessors) replayed(id string) bool {
	return slices.Contains(s.delivered, id) || len(s.ancestors) != 0 && slices.Contains(s.ancestors, steerHistoryKey(id))
}

// Use the same identity rules for early output, creation and completion.
// Only a reference to the exact current parent can disambiguate a reused ID.
func (s *SteerSuccessors) childID(id, parent string, explicit bool) bool {
	return strings.TrimSpace(id) != "" && id != parent && (explicit || !s.replayed(id))
}

// ConflictsWithActive checks only a named successor. A peer can omit the
// terminal ID, but cannot replace the active child with a different ID.
func (s *SteerSuccessors) ConflictsWithActive(active string, payload []byte) bool {
	if active == "" || len(s.ancestors) == 0 {
		return false
	}
	id := gjson.GetBytes(payload, "response.id").Str
	return id != "" && id != active || s.foreignParent(active, payload)
}

// An explicit parent can distinguish a replay from a current response even
// when a peer has reused its ID. Skip the envelope lookup for fresh IDs.
func (s *SteerSuccessors) foreignParent(active string, payload []byte) bool {
	if len(s.ancestors) == 0 || !s.replayed(active) {
		return false
	}
	_, matches := checkSteerParent(payload, s.ancestors[len(s.ancestors)-1])
	return !matches
}

// ConflictingSteerTerminal separates settlement from duplicate detection.
// ObserveFrame leaves the active child intact for unrecognized terminal IDs.
func (t *WebsocketTurn) ConflictingSteerTerminal(payload []byte) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.successors.ConflictsWithActive(t.active, payload)
}

// HasActiveSteer distinguishes a new submission from a replay of an
// anonymous parent. A late receipt for an earlier child is not a submission.
func (t *WebsocketTurn) HasActiveSteer() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended || t.active == "" {
		return false
	}
	return len(t.accepted) > 0 || slices.ContainsFunc(t.submitted, func(s steerUsage) bool {
		return s.parent == t.active
	})
}

// ObserveBody checks only the short interval between creation and confirmation.
// Keep a bounded comparison key, never the payload or the generated text.
func (s *SteerSuccessors) ObserveBody(payload []byte, parent string) bool {
	if s.pending == nil || !s.pending.announced {
		return false
	}
	explicit, matches := steerParentReference(payload, parent)
	if !matches {
		return false
	}
	id := gjson.GetBytes(payload, "response_id")
	if id.Type == gjson.Null {
		id = gjson.GetBytes(payload, "response.id")
	}
	if id.Type == gjson.Null {
		return !s.pending.blocked
	}
	// A matching parent on the first output disambiguates a reused ID
	// for later chunks. Explicit conflicts were rejected above. A named
	// creation or a terminal must still prove its own identity.
	if s.pending.id.value != "" {
		return !s.BodyConflicts(id.Str)
	}
	if s.pending.blocked && !explicit || !s.provisionalChild(id.Str, parent, explicit) {
		return false
	}
	// Lifecycle and metadata frames can be forwarded but cannot select
	// the provisional output. Only actual output events supply a hint.
	kind := gjson.GetBytes(payload, "type").Str
	if strings.HasPrefix(kind, "response.output_") || strings.HasPrefix(kind, "response.content_part.") ||
		strings.HasPrefix(kind, "response.function_call_arguments.") || strings.HasPrefix(kind, "response.reasoning_") {
		s.pending.id = steerHistoryKey(id.Str)
	}
	return true
}

// Remember an explicitly linked ID only for the short interval before the
// first output. An envelope can establish provenance without selecting output
// or allowing a replayed terminal to settle the child.
func (s *SteerSuccessors) provisionalChild(id, parent string, explicit bool) bool {
	if !explicit && s.pending.linked.value != "" && s.pending.linked == steerHistoryKey(id) {
		return true
	}
	if !s.childID(id, parent, explicit) {
		return false
	}
	if explicit && s.replayed(id) {
		s.pending.linked = steerHistoryKey(id)
	}
	return true
}

// Some providers send the response object later. A valid top-level response
// ID can announce a child, but must not bind it or supersede an active ID.
func (s *SteerSuccessors) validAnnouncement(payload []byte, parent string) bool {
	explicit, matches := steerParentReference(payload, parent)
	if !matches {
		return false
	}
	// Inspect the object in place. Only the separate scalar ID below can
	// escape this call, and GetBytes copies that value.
	response := gjson.Get(unsafe.String(unsafe.SliceData(payload), len(payload)), "response")
	if response.Type != gjson.Null && !response.IsObject() {
		return false
	}
	raw := response.Get("id")
	if raw.Type != gjson.Null && raw.Type != gjson.String {
		return false
	}
	top := gjson.GetBytes(payload, "response_id")
	if top.Type == gjson.Null || top.Type == gjson.String && top.Str == "" {
		return response.IsObject()
	}
	return top.Type == gjson.String && s.provisionalChild(top.Str, parent, explicit)
}

// ObserveCreation permits a body before the server assigns a response ID.
// Only a named creation or a matching named terminal advances the chain.
func (s *SteerSuccessors) ObserveCreation(payload []byte, id, parent string) bool {
	if id != "" && s.Accept(payload, id, parent) {
		return true
	}
	if s.pending == nil {
		s.pending = &pendingSteerBody{}
	}
	s.pending.blocked = id != "" || !s.validAnnouncement(payload, parent)
	s.pending.announced = s.pending.announced || !s.pending.blocked
	return false
}

// ConfirmTerminal accepts a child named for the first time at completion.
// A body hint cannot reopen a rejected creation or prove a terminal's ID.
func (s *SteerSuccessors) ConfirmTerminal(payload []byte, id, parent string) bool {
	if s.pending == nil || !s.pending.announced {
		return false
	}
	// A replayed creation cannot erase an earlier valid announcement. Require
	// either a matching body ID or the parent's explicit reference after it.
	explicit, matches := steerParentReference(payload, parent)
	if !matches || !s.childID(id, parent, explicit) {
		return false
	}
	if !explicit && (s.BodyConflicts(id) || s.pending.blocked && s.pending.id.value == "") {
		return false
	}
	s.advance(parent)
	return true
}

// Accept advances only on a new child of the expected parent. A peer can
// omit previous_response_id on both real children and replayed ancestors.
func (s *SteerSuccessors) Accept(payload []byte, id, parent string) bool {
	explicit, matches := steerParentReference(payload, parent)
	if !matches || !s.childID(id, parent, explicit) {
		return false
	}
	s.advance(parent)
	return true
}

func (s *SteerSuccessors) advance(parent string) {
	s.pending = nil
	if len(s.ancestors) == maxSteerHistory {
		s.ancestors = slices.Delete(s.ancestors, 0, 1)
	}
	s.ancestors = append(s.ancestors, steerHistoryKey(parent))
}
