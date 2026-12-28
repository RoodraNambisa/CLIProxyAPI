package executor

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps/codexterminal"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/session"
	"github.com/tidwall/gjson"
)

type websocketTurnKey struct{}

const (
	maxOutstandingSteers = 16
	maxSteerHistory      = 2 * maxOutstandingSteers
	maxSteerIDBytes      = 1024
)

// WebsocketBinding identifies the connection chosen by the normal dispatcher.
type WebsocketBinding struct {
	AuthID, InstanceID, Model string
}

// CorrelationIDs contains only client identifiers allowed by the usage policy.
type CorrelationIDs struct {
	SessionID       string `json:"session_id,omitempty"`
	ParentSessionID string `json:"parent_session_id,omitempty"`
	ClientRequestID string `json:"client_request_id,omitempty"`
}

// Only small values travel with queued controls. Never retain the frame.
type steerUsage struct {
	parent            string
	ids               CorrelationIDs
	tier              *SteerServiceTier
	reasoning         SteerReasoning
	reasoningEligible bool // The executor prepared a snapshot for this parent.
	initial           bool // The idle control that opened this turn.
}

// SteerReasoning carries opaque effort codes and flags owned by the executor.
// The control policy can edit tools and service tier, but never reasoning.
// These three bytes fit in the existing padding of WebsocketProgress.
type SteerReasoning struct {
	Effort, Update, Flags uint8
}

type SteerServiceTier struct{ Client, Effective string }

func steerTierValue(payload []byte) string {
	v := gjson.GetBytes(payload, "service_tier")
	if v.Type != gjson.String || len(v.Str) > 128 {
		return ""
	}
	return strings.Clone(strings.TrimSpace(v.Str))
}

type acceptedSteer struct {
	id    steerHistoryID
	usage steerUsage
}

// History keys are for comparisons only. Keep a digest distinct from any
// literal wire ID, even if the short ID happens to contain the same bytes.
type steerHistoryID struct {
	value  string
	hashed bool
}

func steerHistoryKey(id string) steerHistoryID {
	if len(id) <= maxSteerIDBytes {
		return steerHistoryID{value: id}
	}
	sum := sha256.Sum256([]byte(id))
	return steerHistoryID{value: string(sum[:]), hashed: true}
}

type steerReceipt struct {
	parent, id steerHistoryID
}

// WebsocketTurn coordinates a single reader and the existing serialized writer.
// A control is never submitted on a replacement connection, even on write failure.
type WebsocketTurn struct {
	// Affinity follows the selected routing binding across bootstrap attempts.
	// A manual release takes effect between turns, never during delivery.
	Affinity atomic.Pointer[session.BindingSignal]
	// Routing hints are immutable once the turn is submitted. Never use
	// PreferredAuthID to override a hard pin or continue another connection.
	PreviousAuthID                string
	PreferredAuthID               string
	Transfer                      string
	RecoveryReason                WSRecoveryReason
	AllowRecovery                 bool
	Recovery                      atomic.Pointer[WebsocketRecovery]
	TrackDelivery                 bool
	reportFailure                 func(bool)
	deliveryDone, replayRequested bool
	httpFallback                  atomic.Bool
	LocalInterrupt                atomic.Bool
	connectionChanged             atomic.Bool
	Steering                      bool
	InitialSteer                  []byte
	// Rejection evidence only. The dispatcher freezes these bounded IDs
	// before the reader starts, without retaining a conversation or frames.
	PreviousTerminalIDs []string
	// Set only for a parent whose successful terminal reached this client.
	InitialParentDelivered  bool
	mu                      sync.Mutex
	binding                 WebsocketBinding
	write                   func([]byte) error
	prepareSteer            func([]byte) ([]byte, SteerReasoning, error)
	active, parent, waiting string
	// The reader can finish and detach while its terminal is still queued for
	// downstream delivery. Keep only its ID and whether an idle steer is safe.
	finishedID          string
	finishedCanSteer    bool
	finishedInterrupted bool
	interruptRejected   bool
	initialSteerID      steerHistoryID
	ended, interrupted  bool
	confirmedParent     string
	awaitingID          atomic.Bool
	lateEligible        bool
	lateReasoning       SteerReasoning
	submitted           []steerUsage
	accepted            []acceptedSteer
	retired             []steerReceipt
	settled             []steerHistoryID
	successors          SteerSuccessors
}

func WithWebsocketTurn(ctx context.Context, turn *WebsocketTurn) context.Context {
	return context.WithValue(ctx, websocketTurnKey{}, turn)
}

func WebsocketTurnFromContext(ctx context.Context) *WebsocketTurn {
	if ctx == nil {
		return nil
	}
	turn, _ := ctx.Value(websocketTurnKey{}).(*WebsocketTurn)
	return turn
}

func (t *WebsocketTurn) Bind(binding WebsocketBinding, write func([]byte) error) {
	t.BindWithSteerPolicy(binding, nil, write)
}

// BindWithSteerPolicy applies the selected credential's tool policy before admission.
// A local rejection does not consume a slot or invalidate the active connection.
func (t *WebsocketTurn) BindWithSteerPolicy(binding WebsocketBinding, prepare func([]byte) ([]byte, error), write func([]byte) error) {
	if prepare == nil {
		t.BindWithSteerUsage(binding, nil, write, SteerReasoning{})
		return
	}
	t.BindWithSteerUsage(binding, func(payload []byte) ([]byte, SteerReasoning, error) {
		body, err := prepare(payload)
		return body, SteerReasoning{}, err
	}, write, SteerReasoning{})
}

// BindWithSteerUsage attaches a synchronous control preparation callback.
// Only a successfully written control can enter the acknowledgement queue.
func (t *WebsocketTurn) BindWithSteerUsage(binding WebsocketBinding, prepare func([]byte) ([]byte, SteerReasoning, error), write func([]byte) error, initial SteerReasoning) {
	t.mu.Lock()
	defer t.mu.Unlock()
	firstBinding := t.binding == (WebsocketBinding{})
	t.binding, t.write, t.prepareSteer = binding, write, prepare
	t.finishedID, t.finishedCanSteer = "", false
	t.finishedInterrupted, t.interruptRejected = false, false
	t.initialSteerID = steerHistoryID{}
	t.settled = nil
	t.successors = SteerSuccessors{}
	if firstBinding && t.PreviousAuthID == binding.AuthID {
		t.successors = t.NewSteerSuccessors()
	}
	t.awaitingID.Store(false)
	t.confirmedParent = ""
	if len(t.InitialSteer) > 0 {
		// Idle steers already have their own reporter from the dispatcher.
		t.ended = true
		t.parent = gjson.GetBytes(t.InitialSteer, "previous_response_id").Str
		if firstBinding && t.InitialParentDelivered && t.parent != "" && !t.ConnectionChanged() && t.PreviousAuthID == binding.AuthID {
			t.settled = append(t.settled, steerHistoryKey(t.parent))
		}
		t.submitted = []steerUsage{{initial: true, reasoning: initial, reasoningEligible: true, parent: t.parent}}
	}
}

func (t *WebsocketTurn) Detach() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.write = nil
	t.prepareSteer = nil
	t.active, t.parent = "", ""
	t.ended, t.interrupted, t.confirmedParent = false, false, ""
	t.lateEligible, t.lateReasoning = false, SteerReasoning{}
	t.submitted, t.accepted, t.retired = nil, nil, nil
	t.successors = SteerSuccessors{}
	t.awaitingID.Store(false)
	// The handler may still be forwarding a receipt or a steered parent.
	// Their bounded keys remain valid until the turn is rebound.
}

// ObservedInitialSteer checks the server-assigned ID of the receipt that
// actually consumed the opening control, even after the reader detached.
func (t *WebsocketTurn) ObservedInitialSteer(id string) bool {
	if t == nil || id == "" {
		return false
	}
	key := steerHistoryKey(id)
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.initialSteerID == key
}

// ObservedTerminal checks a final error that was mapped to a top-level frame
// without a response ID. It never authorizes another request or steer.
func (t *WebsocketTurn) ObservedTerminal(id string) bool {
	if t == nil || id == "" {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.finishedID == id
}

// InterruptedParent verifies the terminal that reached the downstream writer.
// Unlike a successful response it can only be referenced on the same socket.
func (t *WebsocketTurn) InterruptedParent(id string) bool {
	if t == nil || id == "" {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.finishedInterrupted && t.finishedID == id
}

func (t *WebsocketTurn) Binding() (WebsocketBinding, string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.binding, t.waiting
}

// AcceptedSteerParent returns the parent already validated by this turn.
// The successor's response.created event need not repeat the parent ID.
func (t *WebsocketTurn) AcceptedSteerParent() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.confirmedParent
}

// WebsocketControlAction distinguishes an applied control from a terminal
// that won the race. Only a steer that was never admitted can run when idle.
type WebsocketControlAction uint8

const (
	WebsocketControlRejected WebsocketControlAction = iota
	WebsocketControlSent
	WebsocketInterruptSettled
	WebsocketSteerWhenIdle
)

var ErrNoActiveResponse = errors.New("no matching active response on this connection")
var ErrControlWrite = errors.New("upstream websocket control write failed")

// Submit validates and reserves before the write under the same lock that
// claims terminal events. This prevents late interrupts crossing turn boundaries.
func (t *WebsocketTurn) Submit(payload []byte, authorize func(WebsocketBinding, bool) error) error {
	return t.SubmitWithUsage(payload, authorize, CorrelationIDs{})
}

// SubmitWithUsage queues bounded evidence only after a successful steer write.
func (t *WebsocketTurn) SubmitWithUsage(payload []byte, authorize func(WebsocketBinding, bool) error, ids CorrelationIDs) error {
	action, err := t.SubmitControl(payload, authorize, ids)
	if err == nil && action != WebsocketControlSent {
		return ErrNoActiveResponse
	}
	return err
}

// SubmitControl classifies terminal races under the same lock as the write.
// An authorization, preparation or write error must never become a retry just
// because the reader observed a terminal after the lock was released.
func (t *WebsocketTurn) SubmitControl(payload []byte, authorize func(WebsocketBinding, bool) error, ids CorrelationIDs) (WebsocketControlAction, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	kind := gjson.GetBytes(payload, "type").Str
	if kind != "response.interrupt" && kind != "response.steer" || authorize == nil {
		return WebsocketControlRejected, ErrNoActiveResponse
	}
	steer := kind == "response.steer"
	key := "response_id"
	if steer {
		if !t.Steering {
			return WebsocketControlRejected, errors.New("response steering is disabled")
		}
		key = "previous_response_id"
		if len(t.submitted)+len(t.accepted) >= maxOutstandingSteers {
			return WebsocketControlRejected, errors.New("too many outstanding steering requests")
		}
	}
	target := gjson.GetBytes(payload, key)
	if target.Type != gjson.String || target.Str == "" {
		return WebsocketControlRejected, ErrNoActiveResponse
	}
	if t.write == nil || t.interrupted || t.active == "" || t.active != target.Str {
		id := target.Str
		if !steer && ((t.active == id && t.interrupted) || (t.active != id && t.settledInterrupt(id))) {
			return WebsocketInterruptSettled, nil
		}
		if steer && t.finishedID == id && t.finishedCanSteer && t.active == "" && t.waiting == "" {
			return WebsocketSteerWhenIdle, nil
		}
		return WebsocketControlRejected, ErrNoActiveResponse
	}
	submitted := steerUsage{ids: ids, parent: t.active}
	if steer && t.prepareSteer != nil {
		if gjson.GetBytes(payload, "service_tier").Exists() {
			submitted.tier = &SteerServiceTier{Client: steerTierValue(payload)}
		}
		prepared, reasoning, err := t.prepareSteer(payload)
		if err != nil {
			return WebsocketControlRejected, err
		}
		submitted.reasoning, submitted.reasoningEligible = reasoning, true
		payload = prepared
		if submitted.tier != nil {
			submitted.tier.Effective = steerTierValue(payload)
		}
	}
	if err := authorize(t.binding, steer); err != nil {
		return WebsocketControlRejected, err
	}
	if err := t.write(payload); err != nil {
		t.write = nil
		return WebsocketControlRejected, ErrControlWrite
	}
	if steer {
		t.submitted = append(t.submitted, submitted)
	} else {
		t.interrupted = true
		t.interruptRejected = false
	}
	return WebsocketControlSent, nil
}

func (t *WebsocketTurn) settledInterrupt(id string) bool {
	// Long IDs participate only in upstream duplicate suppression.
	return len(id) <= maxSteerIDBytes && (t.finishedID == id || slices.Contains(t.settled, steerHistoryKey(id)))
}

// WebsocketProgress describes lifecycle changes without owning response bytes.
type WebsocketProgress struct {
	SteerTier                                           *SteerServiceTier
	Control, Successor, Interrupted, Continue, Finished bool
	SteerReasoning                                      SteerReasoning
	CorrelationIDs                                      CorrelationIDs
}

// WebsocketFrameAction separates forwarding a body from binding a successor
// or settling its usage. Only WebsocketProgress.Successor starts a reporter.
type WebsocketFrameAction uint8

const (
	WebsocketForward WebsocketFrameAction = iota
	WebsocketDuplicateTerminal
	WebsocketLateSteerAccepted
	WebsocketUnconfirmedBody
	WebsocketUnrelatedFrame
	WebsocketUnnamedTerminal
	WebsocketRejectedCreation
	WebsocketInterruptAccepted
	WebsocketInterruptRejected
)

func (t *WebsocketTurn) Observe(kind string, payload []byte) WebsocketProgress {
	progress, _ := t.ObserveFrame(kind, payload)
	return progress
}

// ObserveFrame reports the forwarding decision under the same lock as Submit.
func (t *WebsocketTurn) ObserveFrame(kind string, payload []byte) (result WebsocketProgress, action WebsocketFrameAction) {
	if t == nil {
		return
	}
	switch kind {
	case "response.interrupt.failed", "response.interrupt.accepted":
		return result, t.observeInterruptReceipt(kind, payload)
	case "response.created", "response.completed", "response.incomplete", "response.done", "response.cancelled", "response.canceled", "response.failed", "error", "response.steer.accepted", "response.steer.failed", "response.steer.pending":
	default:
		// Keep ordinary deltas lock-free. Only a nameless creation needs
		// correlation checks while waiting for a definitive response ID.
		if !t.Steering || !t.awaitingID.Load() || !strings.HasPrefix(kind, "response.") || strings.HasPrefix(kind, "response.steer.") {
			return
		}
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.successors.AwaitingID() {
			if !t.successors.ObserveBody(payload, t.parent) {
				return result, WebsocketUnrelatedFrame
			}
			return result, WebsocketUnconfirmedBody
		}
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	switch kind {
	case "response.created":
		if !t.ended && t.active != "" {
			return
		}
		id := gjson.GetBytes(payload, "response.id").Str
		if t.Steering && (!gjson.ValidBytes(payload) || !t.ended && strings.TrimSpace(id) == "") {
			return
		}
		if t.ended {
			if !t.successors.ObserveCreation(payload, id, t.parent) {
				t.awaitingID.Store(true)
				// A replay is still forwarded but cannot provide metadata for
				// a later child whose ID happens to match the stale event.
				if t.successors.pending.blocked {
					return result, WebsocketRejectedCreation
				}
				return result, WebsocketUnconfirmedBody
			}
			t.startSteerSuccessor(&result)
		}
		// GetBytes copies the scalar, so the turn never holds a response frame.
		t.active = id
		t.ended, t.interrupted = false, false
	case "response.steer.accepted", "response.steer.failed", "response.steer.pending":
		result.Control = true
		action = t.observeSteer(kind, payload, &result)
	default:
		outstanding := len(t.submitted) != 0 || len(t.accepted) != 0
		// Read the scalar once. Avoid holding any view of a large output.
		var id gjson.Result
		if kind != "error" && t.active != "" || t.Steering && (t.parent != "" || outstanding) {
			id = gjson.GetBytes(payload, "response.id")
		}
		if t.Steering && (t.parent != "" || outstanding) && len(payload) > 0 {
			// Check a pending child's parent before consulting historical IDs.
			// A named terminal can establish the child and finish it at once.
			if t.ended && t.successors.AwaitingID() && kind != "error" {
				if id.Str == "" {
					return result, WebsocketUnnamedTerminal
				}
				if !gjson.ValidBytes(payload) || !t.successors.ConfirmTerminal(payload, id.Str, t.parent) {
					return result, WebsocketUnrelatedFrame
				}
				t.startSteerSuccessor(&result)
				t.active, t.ended, t.interrupted = id.Str, false, false
				outstanding = len(t.submitted) != 0 || len(t.accepted) != 0
			} else if kind != "error" && id.Str != "" && id.Str != t.active &&
				(t.successors.replayed(id.Str) || slices.Contains(t.settled, steerHistoryKey(id.Str))) && gjson.ValidBytes(payload) {
				return result, WebsocketDuplicateTerminal
			}
			if t.active != "" && (id.Exists() && id.Str != t.active || t.successors.foreignParent(t.active, payload)) {
				return
			}
			// A foreign ID alone is not evidence of a replay. Remember only
			// explicit terminal IDs observed on this steering chain.
			if kind != "error" && outstanding && !t.interrupted && t.active != "" && id.Str == t.active && gjson.ValidBytes(payload) {
				if len(t.settled) == maxSteerHistory {
					t.settled = slices.Delete(t.settled, 0, 1)
				}
				t.settled = append(t.settled, steerHistoryKey(t.active))
			}
		}
		t.finishTerminal(kind, payload, id.Str, outstanding, result.Successor)
		result.Interrupted = t.interrupted
		result.Continue = t.Steering && !t.interrupted && outstanding
	}
	return
}

func (t *WebsocketTurn) observeInterruptReceipt(kind string, payload []byte) WebsocketFrameAction {
	t.mu.Lock()
	defer t.mu.Unlock()
	id := gjson.GetBytes(payload, "response_id").Str
	if !t.interrupted || t.active == "" || (id != "" && id != t.active) {
		return WebsocketForward
	}
	if kind == "response.interrupt.failed" {
		t.interruptRejected = true
		if id != "" {
			return WebsocketInterruptRejected
		}
	} else if id != "" && !t.interruptRejected {
		return WebsocketInterruptAccepted
	}
	return WebsocketForward
}

// Called under the same lock as SubmitControl.
func (t *WebsocketTurn) finishTerminal(kind string, payload []byte, id string, outstanding, successor bool) {
	if !t.ended {
		t.finishedID, t.finishedCanSteer = "", false
		t.finishedInterrupted = false
		if kind != "error" && t.active != "" && len(t.active) <= maxSteerIDBytes &&
			id == t.active {
			t.finishedID = t.active
			t.finishedInterrupted = t.interrupted && !t.interruptRejected && !outstanding &&
				isInterruptedResponse(kind, payload, t.active)
			t.finishedCanSteer = t.Steering && !t.interrupted && !outstanding &&
				(kind == "response.completed" || kind == "response.done") && steerTerminalSucceeded(payload)
		}
		t.lateEligible, t.lateReasoning = false, SteerReasoning{}
		if !successor {
			t.confirmedParent = ""
		}
		t.parent, t.active, t.ended = t.active, "", true
	}
}

func isInterruptedResponse(kind string, payload []byte, id string) bool {
	if kind != "response.incomplete" && kind != "response.done" && kind != "response.completed" {
		return false
	}
	if ref := gjson.GetBytes(payload, "response_id"); ref.Exists() && ref.Str != id {
		return false
	}
	return gjson.GetBytes(payload, "response.status").Str == "incomplete" &&
		gjson.GetBytes(payload, "response.incomplete_details.reason").Str == "interrupted" &&
		codexterminal.Inspect(payload).OK()
}

// startSteerSuccessor consumes one confirmed child exactly once. The same
// progress is required when a terminal supplies the first usable ID.
func (t *WebsocketTurn) startSteerSuccessor(result *WebsocketProgress) {
	t.awaitingID.Store(false)
	result.Successor = true
	t.confirmedParent = ""
	// The server may fold several accepted controls into one response.
	// Only the last surviving acceptance supplies reasoning and attempts.
	if n := len(t.accepted); n > 0 {
		s := t.accepted[n-1].usage
		result.CorrelationIDs, result.SteerTier = s.ids, s.tier
		if s.reasoningEligible && s.parent == t.parent {
			result.SteerReasoning = s.reasoning
			t.confirmedParent = t.parent
		}
		t.retireAccepted()
	} else if s, ok := t.takeSubmitted(t.parent); ok {
		// Some peers create the successor before acknowledging it.
		// Only a unique submission can be confirmed later. It no longer
		// occupies a queue slot or keeps the reader alive.
		if s.parent != "" && !slices.ContainsFunc(t.submitted, func(other steerUsage) bool { return other.parent == s.parent }) {
			result.CorrelationIDs, result.SteerTier = s.ids, s.tier
			t.lateEligible, t.lateReasoning = s.reasoningEligible, s.reasoning
		}
	}
	// Keep only the parent needed to drain late sibling receipts.
	for i := range t.submitted {
		t.submitted[i] = steerUsage{parent: t.submitted[i].parent}
	}
	t.waiting = ""
}

func steerTerminalSucceeded(payload []byte) bool {
	// Some servers use response.done for failed or incomplete turns too.
	status := gjson.GetBytes(payload, "response.status")
	return (!status.Exists() || status.Str == "completed") && codexterminal.Inspect(payload).OK()
}

// The server assigns IDs at acknowledgement. Match in submission order within
// the named parent, or in wire order for peers that omit the parent.
func (t *WebsocketTurn) takeSubmitted(parent string) (steerUsage, bool) {
	for i := range t.submitted {
		if parent == "" || t.submitted[i].parent == parent {
			s := t.submitted[i]
			t.submitted = slices.Delete(t.submitted, i, i+1)
			return s, true
		}
	}
	return steerUsage{}, false
}

// Retain only recent receipt keys so duplicate acknowledgements cannot consume
// another submission. Bound the history even on long-lived steering streams.
func (t *WebsocketTurn) retire(parent string, id steerHistoryID) {
	if len(t.retired) == maxSteerHistory {
		t.retired = slices.Delete(t.retired, 0, 1)
	}
	t.retired = append(t.retired, steerReceipt{steerHistoryKey(parent), id})
}

func (t *WebsocketTurn) retireAccepted() {
	for _, a := range t.accepted {
		t.retire(a.usage.parent, a.id)
	}
	t.accepted = nil
}

// observeSteer runs under mu. A valid receipt settles exactly one submission
// or updates an existing acceptance, even after the parent's terminal frame.
func (t *WebsocketTurn) observeSteer(kind string, payload []byte, progress *WebsocketProgress) WebsocketFrameAction {
	if !t.lateEligible && len(t.submitted) == 0 && len(t.accepted) == 0 || !gjson.ValidBytes(payload) {
		return WebsocketForward
	}
	id := gjson.GetBytes(payload, "steer.id").Str
	parent := gjson.GetBytes(payload, "steer.previous_response_id")
	if strings.TrimSpace(id) == "" || parent.Exists() && parent.Str == "" {
		return WebsocketForward
	}

	var s steerUsage
	idKey := steerHistoryKey(id)
	index := slices.IndexFunc(t.accepted, func(a acceptedSteer) bool { return a.id == idKey })
	if index >= 0 {
		s = t.accepted[index].usage
		if kind == "response.steer.accepted" || parent.Exists() && parent.Str != s.parent {
			return WebsocketForward
		}
		t.accepted = slices.Delete(t.accepted, index, index+1)
	} else {
		parentKey := steerHistoryKey(parent.Str)
		for _, r := range t.retired {
			if r.id == idKey && (!parent.Exists() || r.parent == parentKey) {
				return WebsocketForward
			}
		}
		// A parentless receipt cannot prove a late acceptance or claim a
		// newer submission. Older queued siblings still follow wire order.
		unnamed := !parent.Exists() && (len(t.submitted) == 0 || t.submitted[0].parent == t.active)
		if t.lateEligible && (parent.Str == t.parent || unnamed) {
			settings := t.lateReasoning
			t.lateEligible, t.lateReasoning = false, SteerReasoning{}
			t.retire(t.parent, idKey)
			if kind == "response.steer.accepted" && parent.Str == t.parent {
				t.confirmedParent = t.parent
				progress.SteerReasoning = settings
				return WebsocketLateSteerAccepted
			}
			return WebsocketForward
		}
		var ok bool
		if s, ok = t.takeSubmitted(parent.Str); !ok {
			return WebsocketForward
		}
		if s.initial {
			t.initialSteerID = idKey
		}
	}

	current := t.active
	if t.ended {
		current = t.parent
	}
	// After a successor starts, late siblings can only settle their own
	// outstanding writes. They cannot create a new successor or block input.
	if current != "" && s.parent == current {
		switch kind {
		case "response.steer.accepted":
			t.accepted = append(t.accepted, acceptedSteer{id: idKey, usage: s})
			return WebsocketForward
		case "response.steer.pending":
			t.waiting = current
			t.retireAccepted()
		}
	}
	t.retire(s.parent, idKey)
	progress.Finished = t.ended && len(t.submitted) == 0 && len(t.accepted) == 0
	return WebsocketForward
}

// SteerDiagnostics counts one confirmed successor on the existing binding,
// even if it coalesces several controls. It never owns the opening request's
// retries, credential switches or reservation.
func (t *WebsocketTurn) SteerDiagnostics() *RequestExecutionDiagnostics {
	if t.AcceptedSteerParent() == "" {
		return nil
	}
	d := &RequestExecutionDiagnostics{}
	d.beginAttempt("").markUpstreamCommitted(false, true)
	return d
}

// MarkConnectionChanged invalidates older response references even if the
// replacement connection selected the same credential.
func (t *WebsocketTurn) MarkConnectionChanged() {
	if t != nil {
		t.connectionChanged.Store(true)
	}
}

func (t *WebsocketTurn) ConnectionChanged() bool {
	return t != nil && t.connectionChanged.Load()
}

// WebsocketRecovery is set only on capacity failures. It is advisory; a new
// request must always go through normal credential selection.
type WebsocketRecovery struct {
	Alternative bool
	RetryAt     time.Time
}

// MarkHTTPFallback prevents a successful HTTP response from creating a
// fictitious WebSocket continuation, even on a WS-enabled credential.
func (t *WebsocketTurn) MarkHTTPFallback() {
	if t != nil {
		t.MarkConnectionChanged()
		t.httpFallback.Store(true)
	}
}

// MarkNativeWebsocket records the final transport when a retry successfully
// acquired a WebSocket after HTTP. Earlier parents remain invalid.
func (t *WebsocketTurn) MarkNativeWebsocket() {
	if t != nil {
		t.httpFallback.Store(false)
	}
}

func (t *WebsocketTurn) UsedHTTPFallback() bool {
	return t != nil && t.httpFallback.Load()
}

// ReportAfterDelivery joins the single winning failure publication with the
// handler's decision. Neither side blocks the other or spawns a goroutine.
func (t *WebsocketTurn) ReportAfterDelivery(report func(bool)) {
	t.mu.Lock()
	if !t.deliveryDone {
		t.reportFailure = report
		t.mu.Unlock()
		return
	}
	replay := t.replayRequested
	t.mu.Unlock()
	report(replay)
}

func (t *WebsocketTurn) FinishDelivery(replay bool) {
	if t == nil || !t.TrackDelivery {
		return
	}
	t.mu.Lock()
	if t.deliveryDone {
		t.mu.Unlock()
		return
	}
	t.deliveryDone, t.replayRequested = true, replay
	report := t.reportFailure
	t.reportFailure = nil
	t.mu.Unlock()
	if report != nil {
		report(replay)
	}
}
