package executor

import (
	"context"
	"sync"
)

type chatGPTWebLoginGate struct {
	signal chan struct{}
	refs   int
}

// ChatGPTWebLoginCoordinator serializes account login transactions across
// executor replacements owned by one service.
type ChatGPTWebLoginCoordinator struct {
	capacity *chatGPTWebReloginExecutionGate
	direct   chan struct{}
	mu       sync.Mutex
	gates    map[string]*chatGPTWebLoginGate
}

// NewChatGPTWebLoginCoordinator creates an account login coordinator.
func NewChatGPTWebLoginCoordinator() *ChatGPTWebLoginCoordinator {
	return &ChatGPTWebLoginCoordinator{gates: make(map[string]*chatGPTWebLoginGate)}
}

// beginLogin ties account serialization to the executor that admitted
// this caller. A canceled waiter never acquires or keeps a free account.
func (w *chatGPTWebWork) beginLogin(ctx context.Context, key string) (context.Context, func(), error) {
	op, done, err := w.trackCall(ctx)
	if err != nil {
		return nil, nil, err
	}
	coordinator := w.loginCoordinator()
	gate := coordinator.retain(key)
	acquired := false
	select {
	case gate.signal <- struct{}{}:
		acquired = true
	case <-op.Done():
	}
	release := func() {
		coordinator.release(key, gate, acquired)
		done()
	}
	// Cancellation and the gate can be ready together. Shutdown can also
	// seal admission before the asynchronous cancellation handler runs.
	if err := op.Err(); err != nil {
		release()
		return nil, nil, err
	}
	if w.stopped() {
		release()
		return nil, nil, context.Canceled
	}
	return op, sync.OnceFunc(release), nil
}

func (coordinator *ChatGPTWebLoginCoordinator) retain(key string) *chatGPTWebLoginGate {
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	if coordinator.gates == nil {
		coordinator.gates = make(map[string]*chatGPTWebLoginGate)
	}
	gate := coordinator.gates[key]
	if gate == nil {
		gate = &chatGPTWebLoginGate{signal: make(chan struct{}, 1)}
		coordinator.gates[key] = gate
	}
	gate.refs++
	return gate
}

func (coordinator *ChatGPTWebLoginCoordinator) release(key string, gate *chatGPTWebLoginGate, acquired bool) {
	if acquired {
		<-gate.signal
	}
	coordinator.mu.Lock()
	gate.refs--
	if gate.refs == 0 && coordinator.gates[key] == gate {
		delete(coordinator.gates, key)
	}
	coordinator.mu.Unlock()
}
