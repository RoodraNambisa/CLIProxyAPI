package chatgptweb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastschema/qjs"
	wazerosys "github.com/tetratelabs/wazero/sys"
)

type sentinelQJSWorker struct {
	manager *SentinelRuntimeManager
	mu      sync.Mutex
	closed  bool
}

type sentinelQJSRuntime struct {
	manager              *SentinelRuntimeManager
	runtime              *qjs.Runtime
	cancel               context.CancelFunc
	emptyDir             string
	generation           uint64
	mu                   sync.Mutex
	closed               bool
	contextClosedRuntime atomic.Bool
}

func (lease *sentinelRuntimeLease) runtimeWorker(ctx context.Context) (*sentinelQJSWorker, error) {
	if lease == nil || lease.manager == nil {
		return nil, errors.New("Sentinel SDK runtime lease is unavailable")
	}
	lease.workerMu.Lock()
	defer lease.workerMu.Unlock()
	if lease.worker != nil {
		return lease.worker, nil
	}
	manager := lease.manager
	manager.mu.Lock()
	if count := len(manager.idleWorkers); count > 0 {
		worker := manager.idleWorkers[count-1]
		manager.idleWorkers[count-1] = nil
		manager.idleWorkers = manager.idleWorkers[:count-1]
		manager.mu.Unlock()
		lease.worker = worker
		return worker, nil
	}
	manager.workerCount++
	manager.mu.Unlock()
	worker, err := manager.newQJSWorker(ctx)
	if err != nil {
		manager.mu.Lock()
		if manager.workerCount > 0 {
			manager.workerCount--
		}
		manager.mu.Unlock()
		return nil, err
	}
	lease.worker = worker
	return worker, nil
}

func (manager *SentinelRuntimeManager) newQJSWorker(ctx context.Context) (*sentinelQJSWorker, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &sentinelQJSWorker{manager: manager}, nil
}

func (worker *sentinelQJSWorker) newRuntime(ctx context.Context, generation uint64) (*sentinelQJSRuntime, error) {
	if worker == nil || worker.manager == nil {
		return nil, errors.New("Sentinel SDK worker is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	worker.mu.Lock()
	closed := worker.closed
	worker.mu.Unlock()
	if closed {
		return nil, errors.New("Sentinel SDK worker is closed")
	}
	manager := worker.manager
	active, err := manager.reserveActiveQJS()
	if err != nil {
		return nil, err
	}
	for {
		previous := manager.maxActiveQJS.Load()
		if active <= previous || manager.maxActiveQJS.CompareAndSwap(previous, active) {
			break
		}
	}
	// qjs.New reuses fastschema/qjs's process-wide compiled Wazero module while
	// creating a fresh QuickJS heap for each task. Reusing the heap itself would
	// leak SDK globals and pending promises across credentials.
	emptyDir, err := os.MkdirTemp("", "cliproxy-sentinel-qjs-")
	if err != nil {
		manager.activeQJS.Add(-1)
		return nil, fmt.Errorf("create Sentinel SDK runtime directory: %w", err)
	}
	runtimeContext, cancelRuntime := context.WithCancel(context.WithoutCancel(ctx))
	createRuntime := manager.createRuntime
	if createRuntime == nil {
		createRuntime = func(option qjs.Option) (*qjs.Runtime, error) { return qjs.New(option) }
	}
	runtimeQJS, err := createRuntime(qjs.Option{
		CWD:                emptyDir,
		Context:            runtimeContext,
		CloseOnContextDone: true,
		MemoryLimit:        sentinelSDKMemoryLimit,
		MaxStackSize:       sentinelSDKStackLimit,
		Stdout:             io.Discard,
		Stderr:             io.Discard,
	})
	if err != nil {
		cancelRuntime()
		_ = os.RemoveAll(emptyDir)
		worker.mu.Lock()
		worker.closed = true
		worker.mu.Unlock()
		manager.activeQJS.Add(-1)
		manager.recordError(generation, "sentinel_sdk_runtime_create_failed")
		return nil, fmt.Errorf("create Sentinel SDK runtime: %w", err)
	}
	isolatedRuntime := &sentinelQJSRuntime{
		manager:    manager,
		runtime:    runtimeQJS,
		cancel:     cancelRuntime,
		emptyDir:   emptyDir,
		generation: generation,
	}
	if err = ctx.Err(); err != nil {
		if !isolatedRuntime.close() {
			worker.mu.Lock()
			worker.closed = true
			worker.mu.Unlock()
		}
		return nil, err
	}
	return isolatedRuntime, nil
}

func (worker *sentinelQJSWorker) run(ctx context.Context, generation uint64, task func(*qjs.Runtime) error) (err error) {
	if worker == nil || task == nil {
		return errors.New("Sentinel SDK worker is unavailable")
	}
	runtimeQJS, err := worker.newRuntime(ctx, generation)
	if err != nil {
		return err
	}
	defer func() {
		if !runtimeQJS.close() {
			worker.mu.Lock()
			worker.closed = true
			worker.mu.Unlock()
			if err == nil {
				err = errors.New("Sentinel SDK runtime cleanup failed")
			}
		}
	}()
	return runtimeQJS.run(ctx, task)
}

func (runtimeQJS *sentinelQJSRuntime) run(ctx context.Context, task func(*qjs.Runtime) error) (err error) {
	if runtimeQJS == nil || task == nil {
		return errors.New("Sentinel SDK runtime is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	runtimeQJS.mu.Lock()
	defer runtimeQJS.mu.Unlock()
	if runtimeQJS.closed || runtimeQJS.runtime == nil {
		return errors.New("Sentinel SDK runtime is closed")
	}
	// Wazero reads this stable lifetime context during each function call.
	// Canceling it interrupts an in-flight QuickJS loop and permanently retires
	// the isolated runtime, while successful calls can share Observer state.
	cancellationDone := make(chan struct{})
	stopCancellation := context.AfterFunc(ctx, func() {
		runtimeQJS.cancel()
		close(cancellationDone)
	})
	defer func() {
		cancellationStarted := !stopCancellation()
		if cancellationStarted {
			<-cancellationDone
		}
		if recovered := recover(); recovered != nil {
			recoveredErr := qjs.AnyToError(recovered)
			if sentinelQJSRuntimeClosedByContext(recoveredErr) {
				runtimeQJS.contextClosedRuntime.Store(true)
			}
			err = fmt.Errorf("Sentinel SDK runtime panic: %w", recoveredErr)
		}
		if cancellationStarted && !runtimeQJS.contextClosedRuntime.Load() && sentinelQJSRuntimeObserveCancellation(runtimeQJS.runtime) {
			runtimeQJS.contextClosedRuntime.Store(true)
		}
		if ctx.Err() != nil && err == nil {
			err = ctx.Err()
		}
	}()
	return task(runtimeQJS.runtime)
}

func sentinelQJSRuntimeObserveCancellation(runtimeQJS *qjs.Runtime) (closed bool) {
	if runtimeQJS == nil {
		return false
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			closed = sentinelQJSRuntimeClosedByContext(qjs.AnyToError(recovered))
		}
	}()
	// The callback may cancel the lifetime context after the task's final WASM
	// call. A harmless call makes Wazero observe that cancellation and close the
	// module, so cleanup can release the hard runtime slot with proof of closure.
	runtimeQJS.Call("QJS_GetContext", runtimeQJS.Raw())
	return false
}

func sentinelQJSRuntimeClosedByContext(err error) bool {
	var exitErr *wazerosys.ExitError
	return errors.As(err, &exitErr) && (errors.Is(exitErr, context.Canceled) || errors.Is(exitErr, context.DeadlineExceeded))
}

func (worker *sentinelQJSWorker) close() bool {
	if worker == nil {
		return true
	}
	worker.mu.Lock()
	if worker.closed {
		worker.mu.Unlock()
		return true
	}
	worker.closed = true
	worker.mu.Unlock()
	return true
}

func (worker *sentinelQJSWorker) reusable() bool {
	if worker == nil {
		return false
	}
	worker.mu.Lock()
	defer worker.mu.Unlock()
	return !worker.closed
}

func (manager *SentinelRuntimeManager) reserveActiveQJS() (int64, error) {
	manager.mu.Lock()
	limit := manager.workerLimit
	if manager.busy > limit {
		limit = manager.busy
	}
	manager.mu.Unlock()
	for {
		active := manager.activeQJS.Load()
		if active >= int64(limit) {
			return 0, newSentinelRuntimeError("sentinel_sdk_busy", time.Second, errors.New("Sentinel SDK runtime capacity is full"))
		}
		if manager.activeQJS.CompareAndSwap(active, active+1) {
			return active + 1, nil
		}
	}
}

func (runtimeQJS *sentinelQJSRuntime) close() bool {
	if runtimeQJS == nil {
		return true
	}
	runtimeQJS.mu.Lock()
	if runtimeQJS.closed {
		runtimeQJS.mu.Unlock()
		return true
	}
	runtimeQJS.closed = true
	qjsRuntime := runtimeQJS.runtime
	cancelRuntime := runtimeQJS.cancel
	runtimeQJS.runtime = nil
	runtimeQJS.cancel = nil
	runtimeQJS.mu.Unlock()
	closeRuntime := safeCloseSentinelQJS
	if runtimeQJS.manager != nil && runtimeQJS.manager.closeRuntime != nil {
		closeRuntime = runtimeQJS.manager.closeRuntime
	}
	ok := closeRuntime(qjsRuntime)
	if cancelRuntime != nil {
		cancelRuntime()
	}
	_ = os.RemoveAll(runtimeQJS.emptyDir)
	// WithCloseOnContextDone closes the Wazero module before an interrupted
	// operation returns. A canceled context alone is insufficient: the runtime
	// may have been created without ever entering an operation.
	released := ok || runtimeQJS.contextClosedRuntime.Load()
	if released && runtimeQJS.manager != nil {
		runtimeQJS.manager.activeQJS.Add(-1)
	}
	if !released && runtimeQJS.manager != nil {
		runtimeQJS.manager.recordError(runtimeQJS.generation, "sentinel_sdk_runtime_close_failed")
		runtimeQJS.manager.reclaimFailedQJS(qjsRuntime, closeRuntime, runtimeQJS.generation)
	}
	return released
}

func (manager *SentinelRuntimeManager) reclaimFailedQJS(runtimeQJS *qjs.Runtime, closeRuntime func(*qjs.Runtime) bool, generation uint64) {
	if manager == nil {
		return
	}
	if closeRuntime == nil {
		closeRuntime = safeCloseSentinelQJS
	}
	manager.reclaimMu.Lock()
	if manager.reclaimClosed {
		manager.reclaimMu.Unlock()
		manager.reclaimQJSUntilClosed(runtimeQJS, closeRuntime, generation)
		return
	}
	manager.reclaimWG.Add(1)
	manager.reclaimMu.Unlock()
	go func() {
		defer manager.reclaimWG.Done()
		manager.reclaimQJSUntilClosed(runtimeQJS, closeRuntime, generation)
	}()
}

func (manager *SentinelRuntimeManager) reclaimQJSUntilClosed(runtimeQJS *qjs.Runtime, closeRuntime func(*qjs.Runtime) bool, generation uint64) {
	delay := sentinelSDKReclaimMinDelay
	for {
		time.Sleep(delay)
		if closeRuntime(runtimeQJS) || sentinelQJSRuntimeObserveCancellation(runtimeQJS) {
			manager.activeQJS.Add(-1)
			return
		}
		manager.recordError(generation, "sentinel_sdk_runtime_close_failed")
		if delay < sentinelSDKReclaimMaxDelay {
			delay *= 2
			if delay > sentinelSDKReclaimMaxDelay {
				delay = sentinelSDKReclaimMaxDelay
			}
		}
	}
}

func (manager *SentinelRuntimeManager) stopQJSReclaimers() {
	if manager == nil {
		return
	}
	manager.reclaimMu.Lock()
	if !manager.reclaimClosed {
		manager.reclaimClosed = true
	}
	manager.reclaimMu.Unlock()
	manager.reclaimWG.Wait()
}

func safeCloseSentinelQJS(runtimeQJS *qjs.Runtime) (ok bool) {
	if runtimeQJS == nil {
		return true
	}
	ok = true
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	runtimeQJS.Close()
	return ok
}
