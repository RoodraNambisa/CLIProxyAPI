package executor

import (
	"context"
	"errors"
	"strings"
	"sync"

	"github.com/tidwall/gjson"
)

type websocketTurnKey struct{}

// WebsocketBinding identifies the connection chosen by the normal dispatcher.
type WebsocketBinding struct {
	AuthID, InstanceID, Model string
}

// WebsocketTurn coordinates a single reader and the existing serialized writer.
// A control is never submitted on a replacement connection, even on write failure.
type WebsocketTurn struct {
	Steering                bool
	InitialSteer            []byte
	mu                      sync.Mutex
	binding                 WebsocketBinding
	write                   func([]byte) error
	prepareSteer            func([]byte) ([]byte, error)
	active, parent, waiting string
	ended, interrupted      bool
	submitted               int
	accepted                map[string]struct{}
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
	t.mu.Lock()
	defer t.mu.Unlock()
	t.binding, t.write, t.prepareSteer = binding, write, prepare
	if len(t.InitialSteer) > 0 {
		t.submitted = 1
		t.ended = true
		t.parent = strings.Clone(gjson.GetBytes(t.InitialSteer, "previous_response_id").Str)
	}
}

func (t *WebsocketTurn) Detach() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.write = nil
	t.prepareSteer = nil
	t.active = ""
}

func (t *WebsocketTurn) Binding() (WebsocketBinding, string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.binding, t.waiting
}

var ErrNoActiveResponse = errors.New("no matching active response on this connection")
var ErrControlWrite = errors.New("upstream websocket control write failed")

// Submit validates and reserves before the write under the same lock that
// claims terminal events. This prevents late interrupts crossing turn boundaries.
func (t *WebsocketTurn) Submit(payload []byte, authorize func(WebsocketBinding, bool) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	kind := gjson.GetBytes(payload, "type").Str
	if kind != "response.interrupt" && kind != "response.steer" || authorize == nil {
		return ErrNoActiveResponse
	}
	steer := kind == "response.steer"
	key := "response_id"
	if steer {
		if !t.Steering {
			return errors.New("response steering is disabled")
		}
		key = "previous_response_id"
		if t.submitted+len(t.accepted) >= 16 {
			return errors.New("too many outstanding steering requests")
		}
	}
	if t.write == nil || t.interrupted || t.active == "" || t.active != gjson.GetBytes(payload, key).Str {
		return ErrNoActiveResponse
	}
	if steer && t.prepareSteer != nil {
		prepared, err := t.prepareSteer(payload)
		if err != nil {
			return err
		}
		payload = prepared
	}
	if err := authorize(t.binding, steer); err != nil {
		return err
	}
	if err := t.write(payload); err != nil {
		t.write = nil
		return ErrControlWrite
	}
	if steer {
		t.submitted++
	} else {
		t.interrupted = true
	}
	return nil
}

// WebsocketProgress describes lifecycle changes without owning response bytes.
type WebsocketProgress struct {
	Control, Successor, Interrupted, Continue, Finished bool
}

func (t *WebsocketTurn) Observe(kind string, payload []byte) (result WebsocketProgress) {
	if t == nil {
		return
	}
	switch kind {
	case "response.created", "response.completed", "response.incomplete", "response.done", "response.cancelled", "response.canceled", "response.failed", "error", "response.steer.accepted", "response.steer.failed", "response.steer.pending":
	default:
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	switch kind {
	case "response.created":
		id := gjson.GetBytes(payload, "response.id").Str
		result.Successor = t.ended
		if !t.ended && t.active != "" {
			return
		}
		t.active = strings.Clone(id)
		t.ended, t.interrupted = false, false
		if result.Successor {
			clear(t.accepted)
			t.waiting = ""
		}
	case "response.steer.accepted", "response.steer.failed", "response.steer.pending":
		result.Control = true
		id := gjson.GetBytes(payload, "steer.id").Str
		parent := gjson.GetBytes(payload, "steer.previous_response_id").Str
		if parent != "" && (t.ended && parent != t.parent || !t.ended && parent != t.active) {
			return
		}
		_, known := t.accepted[id]
		if !known && t.submitted == 0 {
			return
		}
		if !known {
			t.submitted--
		}
		switch kind {
		case "response.steer.accepted":
			if t.accepted == nil {
				t.accepted = make(map[string]struct{})
			}
			t.accepted[strings.Clone(id)] = struct{}{}
		case "response.steer.pending":
			t.waiting = strings.Clone(parent)
			if t.waiting == "" {
				t.waiting = t.active
				if t.ended {
					t.waiting = t.parent
				}
			}
			clear(t.accepted)
		case "response.steer.failed":
			delete(t.accepted, id)
		}
		result.Finished = t.ended && t.submitted == 0 && len(t.accepted) == 0
	default:
		result.Interrupted = t.interrupted
		t.parent, t.active, t.ended = t.active, "", true
		result.Continue = t.Steering && !t.interrupted && (t.submitted != 0 || len(t.accepted) != 0)
	}
	return
}
