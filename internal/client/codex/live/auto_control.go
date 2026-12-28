package live

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// One reader owns the upstream connection for the lifetime of the call.
// An authenticated client can join the same socket without a second dial.
// No request context or downstream connection survives its owner.
type autoControl struct {
	ctx      context.Context
	cancel   context.CancelFunc
	target   controlTarget
	greeting []byte
	settled  chan struct{}

	mu         sync.Mutex
	link       *controlLink
	peer       *controlPeer
	recovering chan struct{}
	ending     bool
}

func newAutoControl(target controlTarget, link *controlLink) *autoControl {
	ctx, cancel := context.WithCancel(target.lease.Context())
	return &autoControl{ctx: ctx, cancel: cancel, target: target, greeting: link.greeting, link: link, settled: make(chan struct{})}
}

func (a *autoControl) stop() {
	if a == nil {
		return
	}
	a.cancel()
	a.mu.Lock()
	link, peer := a.link, a.peer
	a.mu.Unlock()
	if link != nil {
		closeRealtimeSocket(link.conn)
	}
	if peer != nil {
		closeRealtimeSocket(peer.conn)
	}
}

func (a *autoControl) start(store *callStore, call *liveCall) {
	call.usage.observe(a.greeting)
	go a.run(store, call)
}

func (a *autoControl) run(store *callStore, call *liveCall) {
	a.mu.Lock()
	link := a.link
	a.mu.Unlock()
	for retries := 0; ; retries++ {
		a.consume(link, call.usage)
		closeRealtimeSocket(link.conn)
		closed := call.usage.upstreamClosed()
		a.mu.Lock()
		peer := a.peer
		a.link = nil
		reconnect := !closed && a.ctx.Err() == nil && retries < 2
		if reconnect {
			a.recovering = make(chan struct{})
		}
		a.mu.Unlock()
		if peer != nil && !reconnect {
			closeRealtimeSocket(peer.conn)
		}
		if closed {
			close(a.settled)
			store.finishClosed(call)
			return
		}
		if a.ctx.Err() != nil {
			return
		}
		if !reconnect {
			call.usage.controlResult(false)
			return
		}
		// Reattach to this exact ID and lease. Never replay an offer or any
		// downstream command after loss of the control socket.
		select {
		case <-time.After(controlRetryDelay):
		case <-a.ctx.Done():
		}
		if a.ctx.Err() != nil {
			return
		}
		link, _ = a.target.open(a.ctx, false)
		a.mu.Lock()
		aborted := a.ctx.Err() != nil
		if !aborted {
			a.link = link
		}
		peer = a.peer
		close(a.recovering)
		a.recovering = nil
		a.mu.Unlock()
		if aborted && link != nil {
			closeRealtimeSocket(link.conn)
		}
		call.usage.controlResult(!aborted && link != nil)
		if aborted || link == nil {
			if peer != nil {
				closeRealtimeSocket(peer.conn)
			}
			return
		}
	}
}

func (a *autoControl) consume(link *controlLink, meter *sessionUsage) {
	var sample usageFrame
	var buf []byte
	for a.ctx.Err() == nil {
		kind, r, err := link.conn.NextReader()
		if err != nil {
			return
		}
		a.mu.Lock()
		peer := a.peer
		if peer != nil {
			peer.writes.Add(1)
		}
		a.mu.Unlock()
		sample.source = r
		if peer != nil {
			if buf == nil {
				buf = make([]byte, 8192)
			}
			peer.forward(kind, &sample, buf)
			clear(buf)
			peer.writes.Done()
		}
		// Always finish sampling, including when a client disconnected during a
		// frame. Only bounded upstream usage events affect the meter.
		if _, err = io.Copy(io.Discard, &sample); err != nil {
			return
		}
		sample.complete(meter)
		if meter.upstreamClosed() {
			return
		}
	}
}

// Only an explicit authenticated hangup can ask the observer to close a
// session. An empty HTTP hangup may otherwise destroy the last usage event.
func (a *autoControl) gracefulHangup(ctx context.Context) bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	link := a.link
	if link == nil || a.ending || !link.writer.TryLock() {
		a.mu.Unlock()
		return false
	}
	a.ending = true
	a.mu.Unlock()
	defer func() { a.mu.Lock(); a.ending = false; a.mu.Unlock() }()
	deadline := time.Now().Add(1500 * time.Millisecond)
	_ = link.conn.SetWriteDeadline(deadline)
	err := link.conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"session.close"}`))
	_ = link.conn.SetWriteDeadline(time.Time{})
	link.writer.Unlock()
	if err != nil {
		return false
	}
	select {
	case <-a.settled:
		return true
	case <-time.After(time.Until(deadline)):
	case <-ctx.Done():
	case <-a.ctx.Done():
	}
	return false
}
