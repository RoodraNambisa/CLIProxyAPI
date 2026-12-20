package chatgptweb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
)

// SentinelObserver retains one request-scoped Go VM or SDK instance.
type SentinelObserver struct {
	compatibilityUsage *atomic.Bool
	manager            *SentinelRuntimeManager
	generation         uint64
	request            SentinelSDKRequest
	ctx                context.Context
	cancel             context.CancelFunc
	ready              chan struct{}
	sdkFallbackAllowed bool

	mu              sync.Mutex
	fallbackMu      sync.Mutex
	reservation     *sentinelRuntimeReservation
	lease           *sentinelRuntimeLease
	source          *sentinelSourceCacheEntry
	instance        *sentinelQJSInstance
	goVM            *conversationSentinelObserverVM
	err             error
	closed          bool
	counted         bool
	fallbackCounted bool
	closeOnce       sync.Once
}

// BeginObserver initializes collector work only when the challenge requires
// both collector and snapshot programs. Compatible Go work finishes before
// return; an SDK compatibility fallback continues asynchronously.
func (manager *SentinelRuntimeManager) BeginObserver(ctx context.Context, request SentinelSDKRequest) (*SentinelObserver, error) {
	return manager.beginObserver(ctx, request, false)
}

func (manager *SentinelRuntimeManager) beginObserver(ctx context.Context, request SentinelSDKRequest, sdkOnly bool) (*SentinelObserver, error) {
	if manager == nil || !sentinelObserverRequired(request.Challenge) {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	observerCtx, cancel := context.WithCancel(ctx)
	observer := &SentinelObserver{
		manager: manager,
		request: request,
		ctx:     observerCtx,
		cancel:  cancel,
		ready:   make(chan struct{}),
	}
	if request.Environment.Compatibility != nil {
		observer.compatibilityUsage = &atomic.Bool{}
		request.Environment.compatibilityUsage = observer.compatibilityUsage
		observer.request = request
	}
	manager.mu.Lock()
	if manager.closed {
		manager.mu.Unlock()
		cancel()
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel runtime is closed"))
	}
	observer.sdkFallbackAllowed = manager.config.Enabled && !manager.clearWhenIdle
	generation := manager.cacheGeneration
	observer.generation = generation
	manager.observers[observer] = struct{}{}
	manager.mu.Unlock()
	observerConfig, _ := request.Challenge["so"].(map[string]any)
	var goVM *conversationSentinelObserverVM
	var err error
	if sdkOnly {
		err = &SentinelCompatibilityError{Kind: SentinelCompatibilityUnsupportedValue, ProgramKind: SentinelProgramObserverCollect}
	} else {
		goVM, err = newConversationSentinelObserverVM(
			observerCtx,
			stringValue(observerConfig["collector_dx"]),
			stringValue(observerConfig["snapshot_dx"]),
			request.RequirementsToken,
			request.Environment,
			manager.random,
			manager.now,
		)
	}
	if err == nil {
		observer.installGoVM(goVM)
		close(observer.ready)
		return observer, nil
	}
	var compatibility *SentinelCompatibilityError
	if !errors.As(err, &compatibility) {
		observer.setError(err)
		close(observer.ready)
		return observer, nil
	}
	manager.recordCompatibility(generation, compatibility)
	if !observer.sdkFallbackAllowed {
		observer.setError(newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime is disabled")))
		close(observer.ready)
		return observer, nil
	}
	reservation, reserveErr := manager.reserve(observerCtx, sentinelPriorityObserverCollector)
	if reserveErr != nil {
		observer.setError(reserveErr)
		close(observer.ready)
		observer.Close()
		var runtimeErr *SentinelRuntimeError
		if errors.As(reserveErr, &runtimeErr) && runtimeErr.Code == "sentinel_sdk_unavailable" {
			return nil, nil
		}
		return nil, reserveErr
	}
	observer.reservation = reservation
	go observer.initializeSDK()
	return observer, nil
}

func sentinelObserverRequired(challenge map[string]any) bool {
	observer, _ := challenge["so"].(map[string]any)
	return boolValue(observer["required"]) && stringValue(observer["collector_dx"]) != "" && stringValue(observer["snapshot_dx"]) != ""
}

func (observer *SentinelObserver) initializeSDK() {
	defer close(observer.ready)
	lease, err := observer.reservation.wait(observer.ctx)
	if err != nil {
		observer.setError(err)
		return
	}
	keepLease := false
	defer func() {
		if !keepLease {
			lease.release()
		}
	}()
	instance, source, err := observer.startSDK(observer.ctx, lease)
	if err != nil {
		observer.setError(err)
		return
	}
	if !observer.installSDK(lease, source, instance, true) {
		instance.close()
		observer.setError(newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK Observer was closed during initialization")))
		return
	}
	keepLease = true
}

func (observer *SentinelObserver) installGoVM(goVM *conversationSentinelObserverVM) bool {
	observer.manager.mu.Lock()
	if observer.manager.closed {
		observer.manager.mu.Unlock()
		goVM.Close()
		observer.setError(newSentinelRuntimeError("sentinel_session_observer_unavailable", 0, errors.New("Sentinel Observer runtime is closed")))
		return false
	}
	observer.mu.Lock()
	if observer.closed {
		observer.mu.Unlock()
		observer.manager.mu.Unlock()
		goVM.Close()
		return false
	}
	observer.goVM = goVM
	observer.counted = true
	observer.mu.Unlock()
	observer.manager.observerSessions++
	observer.manager.sessionObserverCount++
	observer.manager.mu.Unlock()
	return true
}

func (observer *SentinelObserver) startSDK(ctx context.Context, lease *sentinelRuntimeLease) (*sentinelQJSInstance, *sentinelSourceCacheEntry, error) {
	if observer == nil || observer.manager == nil || lease == nil {
		return nil, nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK Observer is unavailable"))
	}
	source, err := observer.manager.sourceForTask(ctx, observer.request)
	if err != nil {
		var runtimeErr *SentinelRuntimeError
		if errors.As(err, &runtimeErr) {
			return nil, nil, err
		}
		return nil, nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK source is unavailable"))
	}
	if retryAfter, open := observer.manager.circuitRetryAfter(source.hash, observer.request.Environment.Compatibility.Version()); open {
		return nil, nil, newSentinelRuntimeError("sentinel_sdk_unavailable", retryAfter, errors.New("Sentinel SDK circuit breaker is open"))
	}
	bytecode, err := observer.manager.bytecodeWithLease(ctx, source, sentinelPriorityObserverCollector, lease)
	if err != nil {
		var runtimeErr *SentinelRuntimeError
		if errors.As(err, &runtimeErr) {
			return nil, nil, err
		}
		return nil, nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK bytecode is unavailable"))
	}
	instance, err := observer.manager.newSDKInstance(ctx, lease, observer.request, source, bytecode)
	if err != nil {
		recordSentinelCircuitForError(observer.manager, ctx, source.generation, source.hash, err, observer.request.Environment.Compatibility.Version())
		var runtimeErr *SentinelRuntimeError
		if errors.As(err, &runtimeErr) {
			return nil, nil, err
		}
		return nil, nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK Observer initialization failed"))
	}
	instance.ctx = observer.ctx
	if _, err = instance.call(ctx, "startObserver", map[string]any{
		"challenge":          observer.request.Challenge,
		"requirements_token": observer.request.RequirementsToken,
	}); err != nil {
		instance.close()
		recordSentinelCircuitForError(observer.manager, ctx, source.generation, source.hash, err, observer.request.Environment.Compatibility.Version())
		return nil, nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK collector failed"))
	}
	return instance, source, nil
}

func (observer *SentinelObserver) promoteToSDK(ctx context.Context, countObserverFallback bool) error {
	callCtx, cancel := observer.callContext(ctx)
	defer cancel()
	lease, err := observer.manager.acquire(callCtx, sentinelPriorityObserverCollector)
	if err != nil {
		return err
	}
	keepLease := false
	defer func() {
		if !keepLease {
			lease.release()
		}
	}()
	instance, source, err := observer.startSDK(callCtx, lease)
	if err != nil {
		return err
	}
	if !observer.installSDK(lease, source, instance, countObserverFallback) {
		instance.close()
		return newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK Observer was closed during initialization"))
	}
	keepLease = true
	return nil
}

func (observer *SentinelObserver) installSDK(lease *sentinelRuntimeLease, source *sentinelSourceCacheEntry, instance *sentinelQJSInstance, countObserverFallback bool) bool {
	if observer == nil || observer.manager == nil || lease == nil || source == nil || instance == nil {
		return false
	}
	observer.manager.mu.Lock()
	if !observer.manager.generationActiveLocked(source.generation) {
		observer.manager.mu.Unlock()
		return false
	}
	observer.mu.Lock()
	if observer.closed {
		observer.mu.Unlock()
		observer.manager.mu.Unlock()
		return false
	}
	oldGoVM := observer.goVM
	wasCounted := observer.counted
	observer.goVM = nil
	observer.lease = lease
	observer.source = source
	observer.instance = instance
	observer.counted = true
	if countObserverFallback && !observer.fallbackCounted {
		observer.fallbackCounted = true
		observer.manager.compatibilityFallbacks++
		observer.manager.observerFallbacks++
	}
	observer.mu.Unlock()
	if !wasCounted {
		observer.manager.observerSessions++
		observer.manager.sessionObserverCount++
	}
	observer.manager.lastError = ""
	observer.manager.mu.Unlock()
	if oldGoVM != nil {
		oldGoVM.Close()
	}
	return true
}

func (observer *SentinelObserver) ensureSDK(ctx context.Context, countObserverFallback bool) error {
	observer.fallbackMu.Lock()
	defer observer.fallbackMu.Unlock()
	if !observer.sdkFallbackAllowed {
		return newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime is disabled"))
	}
	observer.mu.Lock()
	if observer.closed {
		observer.mu.Unlock()
		return errors.New("Sentinel Observer is closed")
	}
	if observer.instance != nil && observer.lease != nil {
		observer.mu.Unlock()
		return nil
	}
	observer.mu.Unlock()
	return observer.promoteToSDK(ctx, countObserverFallback)
}

func (observer *SentinelObserver) callContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	callCtx, cancel := context.WithCancel(ctx)
	if observer == nil || observer.ctx == nil {
		return callCtx, cancel
	}
	stopLifetimeCancellation := context.AfterFunc(observer.ctx, cancel)
	return callCtx, func() {
		stopLifetimeCancellation()
		cancel()
	}
}

func (observer *SentinelObserver) setError(err error) {
	observer.mu.Lock()
	observer.err = err
	observer.mu.Unlock()
}

func (observer *SentinelObserver) wait(ctx context.Context) error {
	if observer == nil {
		return errors.New("Sentinel Observer is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-observer.ready:
		observer.mu.Lock()
		defer observer.mu.Unlock()
		if observer.err != nil {
			return observer.err
		}
		if observer.closed || (observer.instance == nil && observer.goVM == nil) {
			return errors.New("Sentinel Observer is closed")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (observer *SentinelObserver) solveTurnstile(ctx context.Context) (string, error) {
	if err := observer.wait(ctx); err != nil {
		return "", err
	}
	if err := observer.ensureSDK(ctx, false); err != nil {
		return "", err
	}
	observer.mu.Lock()
	instance := observer.instance
	request := observer.request
	observer.mu.Unlock()
	callCtx, cancel := observer.callContext(ctx)
	defer cancel()
	return instance.call(callCtx, "solveTurnstile", map[string]any{
		"challenge":          request.Challenge,
		"requirements_token": request.RequirementsToken,
	})
}

// Snapshot returns the one-request OpenAI-Sentinel-So-Token payload.
func (observer *SentinelObserver) Snapshot(ctx context.Context) (string, error) {
	if err := observer.wait(ctx); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return "", err
		}
		var runtimeErr *SentinelRuntimeError
		if errors.As(err, &runtimeErr) {
			if runtimeErr.Code == "sentinel_sdk_busy" {
				return "", err
			}
			return "", newSentinelRuntimeError("sentinel_session_observer_unavailable", runtimeErr.RetryAfter, errors.New("Sentinel Session Observer is unavailable"))
		}
		return "", newSentinelRuntimeError("sentinel_session_observer_unavailable", 0, errors.New("Sentinel Session Observer is unavailable"))
	}
	callCtx, cancel := observer.callContext(ctx)
	defer cancel()
	observer.mu.Lock()
	goVM := observer.goVM
	instance := observer.instance
	request := observer.request
	observer.mu.Unlock()
	var snapshot string
	var err error
	useSDK := goVM == nil
	if goVM != nil {
		snapshot, err = goVM.Snapshot(callCtx)
		if err != nil {
			var compatibility *SentinelCompatibilityError
			if !errors.As(err, &compatibility) {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return "", err
				}
				return "", newSentinelRuntimeError("sentinel_session_observer_unavailable", 0, errors.New("Sentinel Go VM snapshot failed"))
			}
			observer.manager.recordCompatibility(observer.generation, compatibility)
			if err = observer.ensureSDK(callCtx, true); err != nil {
				return "", observer.snapshotRuntimeError(err)
			}
			observer.mu.Lock()
			instance = observer.instance
			observer.mu.Unlock()
			useSDK = true
		}
	}
	if useSDK {
		if instance == nil {
			return "", newSentinelRuntimeError("sentinel_session_observer_unavailable", 0, errors.New("Sentinel SDK Observer is unavailable"))
		}
		observer.mu.Lock()
		hash := ""
		generation := uint64(0)
		if observer.source != nil {
			hash = observer.source.hash
			generation = observer.source.generation
		}
		observer.mu.Unlock()
		snapshot, err = instance.call(callCtx, "snapshotObserver", map[string]any{"challenge": request.Challenge})
		if err != nil {
			recordSentinelCircuitForError(observer.manager, callCtx, generation, hash, err, observer.request.Environment.Compatibility.Version())
			return "", newSentinelRuntimeError("sentinel_session_observer_unavailable", 0, errors.New("Sentinel SDK snapshot failed"))
		}
	}
	snapshot = strings.TrimSpace(snapshot)
	if snapshot == "" {
		return "", newSentinelRuntimeError("sentinel_session_observer_unavailable", 0, errors.New("Sentinel Observer snapshot is empty"))
	}
	challengeToken := stringValue(request.Challenge["token"])
	if challengeToken == "" {
		return snapshot, nil
	}
	payload, err := json.Marshal(map[string]any{
		"so":   snapshot,
		"c":    challengeToken,
		"id":   strings.TrimSpace(request.DeviceID),
		"flow": strings.TrimSpace(request.Flow),
	})
	if err != nil {
		return "", newSentinelRuntimeError("sentinel_session_observer_unavailable", 0, errors.New("encode Sentinel Observer token"))
	}
	return string(payload), nil
}

func (observer *SentinelObserver) snapshotRuntimeError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var runtimeErr *SentinelRuntimeError
	if errors.As(err, &runtimeErr) {
		if runtimeErr.Code == "sentinel_sdk_busy" {
			return err
		}
		return newSentinelRuntimeError("sentinel_session_observer_unavailable", runtimeErr.RetryAfter, errors.New("Sentinel SDK Observer is unavailable"))
	}
	return newSentinelRuntimeError("sentinel_session_observer_unavailable", 0, errors.New("Sentinel Observer is unavailable"))
}

// Close cancels and releases a request-scoped Observer instance.
func (observer *SentinelObserver) Close() {
	if observer == nil {
		return
	}
	observer.closeOnce.Do(func() {
		if observer.cancel != nil {
			observer.cancel()
		}
		<-observer.ready
		observer.fallbackMu.Lock()
		defer observer.fallbackMu.Unlock()
		observer.mu.Lock()
		observer.closed = true
		instance := observer.instance
		goVM := observer.goVM
		lease := observer.lease
		counted := observer.counted
		observer.instance = nil
		observer.goVM = nil
		observer.lease = nil
		observer.counted = false
		observer.mu.Unlock()
		if instance != nil {
			instance.close()
		}
		if goVM != nil {
			goVM.Close()
		}
		observer.manager.recordCompatibilityUse(observer.compatibilityUsage)
		if lease != nil {
			lease.release()
		}
		if counted {
			observer.manager.mu.Lock()
			if observer.manager.observerSessions > 0 {
				observer.manager.observerSessions--
			}
			delete(observer.manager.observers, observer)
			workersToClose := observer.manager.finishDrainLocked()
			observer.manager.mu.Unlock()
			closeSentinelQJSWorkers(workersToClose)
			return
		}
		observer.manager.mu.Lock()
		delete(observer.manager.observers, observer)
		workersToClose := observer.manager.finishDrainLocked()
		observer.manager.mu.Unlock()
		closeSentinelQJSWorkers(workersToClose)
	})
}
