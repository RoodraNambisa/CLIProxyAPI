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

// trackLogin protects a unit of work against shutdown. It never acquires an
// account gate. Management holds the gate across both login and persistence,
// while direct Login calls only need the executor's cancellation and drain.
func (w *chatGPTWebWork) trackLogin(ctx context.Context) (context.Context, func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	life := w.admit(&w.logins)
	if life == nil {
		return nil, nil, context.Canceled
	}
	op, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(life, cancel)
	release := func() {
		stop()
		cancel()
		w.logins.Done()
	}
	if life.Err() != nil || w.stopped() {
		release()
		return nil, nil, context.Canceled
	}
	return op, release, nil
}

// beginLogin ties account serialization to the executor that admitted
// this caller. A canceled waiter never acquires or keeps a free account.
func (w *chatGPTWebWork) beginLogin(ctx context.Context, key string) (context.Context, func(), error) {
	op, done, err := w.trackLogin(ctx)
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
