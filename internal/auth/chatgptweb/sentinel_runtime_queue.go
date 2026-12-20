package chatgptweb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync/atomic"
	"time"
)

func (manager *SentinelRuntimeManager) reserve(ctx context.Context, priority sentinelTaskPriority) (*sentinelRuntimeReservation, error) {
	if manager == nil {
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime is unavailable"))
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	return manager.reserveLocked(priority)
}

func (manager *SentinelRuntimeManager) reserveLocked(priority sentinelTaskPriority) (*sentinelRuntimeReservation, error) {
	if manager.closed || (!manager.config.Enabled && !manager.clearWhenIdle) {
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime is disabled"))
	}
	observer := priority == sentinelPriorityObserverCollector
	if manager.canGrantLocked(observer) {
		manager.busy++
		if observer {
			manager.observerBusy++
		}
		manager.initialized = true
		return &sentinelRuntimeReservation{manager: manager, observer: observer, granted: true}, nil
	}
	if manager.queued >= manager.config.QueueSize {
		return nil, newSentinelRuntimeError("sentinel_sdk_busy", time.Second, errors.New("Sentinel SDK runtime queue is full"))
	}
	waiter := &sentinelRuntimeWaiter{ready: make(chan error, 1), priority: priority}
	manager.queues[priority] = append(manager.queues[priority], waiter)
	manager.queued++
	return &sentinelRuntimeReservation{manager: manager, observer: observer, waiter: waiter}, nil
}

func (reservation *sentinelRuntimeReservation) wait(ctx context.Context) (*sentinelRuntimeLease, error) {
	if reservation == nil || reservation.manager == nil {
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime reservation is unavailable"))
	}
	if reservation.granted {
		return &sentinelRuntimeLease{manager: reservation.manager, observer: reservation.observer}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	waiter := reservation.waiter
	if waiter == nil {
		return nil, newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK runtime reservation is invalid"))
	}

	select {
	case err := <-waiter.ready:
		if err != nil {
			return nil, err
		}
		return &sentinelRuntimeLease{manager: reservation.manager, observer: reservation.observer}, nil
	case <-ctx.Done():
		reservation.manager.mu.Lock()
		removed := reservation.manager.removeWaiterLocked(waiter)
		workersToClose := reservation.manager.finishDrainLocked()
		reservation.manager.mu.Unlock()
		closeSentinelQJSWorkers(workersToClose)
		if !removed {
			err := <-waiter.ready
			if err == nil {
				reservation.manager.release(&sentinelRuntimeLease{manager: reservation.manager, observer: reservation.observer})
			}
		}
		return nil, ctx.Err()
	}
}

func (manager *SentinelRuntimeManager) acquire(ctx context.Context, priority sentinelTaskPriority) (*sentinelRuntimeLease, error) {
	reservation, err := manager.reserve(ctx, priority)
	if err != nil {
		return nil, err
	}
	return reservation.wait(ctx)
}

func (manager *SentinelRuntimeManager) release(lease *sentinelRuntimeLease) {
	if manager == nil || lease == nil {
		return
	}
	lease.workerMu.Lock()
	worker := lease.worker
	broken := lease.broken
	lease.worker = nil
	lease.workerMu.Unlock()
	if worker != nil && !worker.reusable() {
		broken = true
	}
	var workersToClose []*sentinelQJSWorker
	manager.mu.Lock()
	if manager.busy > 0 {
		manager.busy--
	}
	if lease.observer && manager.observerBusy > 0 {
		manager.observerBusy--
	}
	if worker != nil {
		if broken || manager.closed || (!manager.config.Enabled && !manager.clearWhenIdle) || manager.workerCount > manager.workerLimit {
			if manager.workerCount > 0 {
				manager.workerCount--
			}
			workersToClose = append(workersToClose, worker)
		} else {
			manager.idleWorkers = append(manager.idleWorkers, worker)
		}
	}
	if manager.clearWhenIdle {
		manager.grantQueuedLocked()
	}
	workersToClose = append(workersToClose, manager.finishDrainLocked()...)
	if manager.closed || (!manager.config.Enabled && !manager.clearWhenIdle) {
		manager.mu.Unlock()
		closeSentinelQJSWorkers(workersToClose)
		return
	}
	manager.grantQueuedLocked()
	manager.mu.Unlock()
	closeSentinelQJSWorkers(workersToClose)
}

func (manager *SentinelRuntimeManager) grantQueuedLocked() {
	for manager.busy < manager.workerLimit && manager.queued > 0 {
		waiter := manager.popGrantableWaiterLocked()
		if waiter == nil {
			return
		}
		manager.busy++
		if waiter.priority == sentinelPriorityObserverCollector {
			manager.observerBusy++
		}
		manager.initialized = true
		waiter.ready <- nil
	}
}

func (manager *SentinelRuntimeManager) popGrantableWaiterLocked() *sentinelRuntimeWaiter {
	for priority := sentinelTaskPriority(0); priority < sentinelPriorityCount; priority++ {
		queue := manager.queues[priority]
		if len(queue) == 0 {
			continue
		}
		if !manager.canGrantLocked(priority == sentinelPriorityObserverCollector) {
			continue
		}
		return manager.popWaiterLocked(priority)
	}
	return nil
}

func (manager *SentinelRuntimeManager) popWaiterLocked(priority sentinelTaskPriority) *sentinelRuntimeWaiter {
	queue := manager.queues[priority]
	if len(queue) == 0 {
		return nil
	}
	waiter := queue[0]
	copy(queue, queue[1:])
	queue[len(queue)-1] = nil
	manager.queues[priority] = queue[:len(queue)-1]
	manager.queued--
	return waiter
}

func (manager *SentinelRuntimeManager) canGrantLocked(observer bool) bool {
	if manager.busy >= manager.workerLimit {
		return false
	}
	if observer && manager.workerLimit > 1 && manager.observerBusy >= manager.workerLimit-1 {
		return false
	}
	return true
}

func (manager *SentinelRuntimeManager) removeWaiterLocked(target *sentinelRuntimeWaiter) bool {
	if target == nil {
		return false
	}
	queue := manager.queues[target.priority]
	for index, waiter := range queue {
		if waiter != target {
			continue
		}
		copy(queue[index:], queue[index+1:])
		queue[len(queue)-1] = nil
		manager.queues[target.priority] = queue[:len(queue)-1]
		manager.queued--
		return true
	}
	return false
}

func (manager *SentinelRuntimeManager) rejectQueuedLocked(err error) {
	for priority := sentinelTaskPriority(0); priority < sentinelPriorityCount; priority++ {
		for _, waiter := range manager.queues[priority] {
			waiter.ready <- err
		}
		manager.queues[priority] = nil
	}
	manager.queued = 0
}

func newSentinelRuntimeError(code string, retryAfter time.Duration, err error) *SentinelRuntimeError {
	return &SentinelRuntimeError{Code: code, RetryAfter: retryAfter, Err: err}
}

func (manager *SentinelRuntimeManager) generationActiveLocked(generation uint64) bool {
	return manager.cacheGeneration == generation && !manager.closed && (manager.config.Enabled || manager.clearWhenIdle)
}

func (manager *SentinelRuntimeManager) requireGeneration(generation uint64) error {
	manager.mu.Lock()
	active := manager.generationActiveLocked(generation)
	manager.mu.Unlock()
	if active {
		return nil
	}
	return newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK task belongs to a stale runtime generation"))
}

func (manager *SentinelRuntimeManager) recordError(generation uint64, code string) {
	manager.mu.Lock()
	if manager.generationActiveLocked(generation) {
		manager.lastError = code
	}
	manager.mu.Unlock()
}

func (manager *SentinelRuntimeManager) recordCompatibilityUse(usage *atomic.Bool) {
	if manager == nil || usage == nil || !usage.Load() {
		return
	}
	manager.mu.Lock()
	manager.goVMExtensionUses++
	manager.mu.Unlock()
}

func (manager *SentinelRuntimeManager) recordSDKTurnstileSuccess(generation uint64, reason sentinelSDKTurnstileReason) {
	manager.mu.Lock()
	if manager.generationActiveLocked(generation) {
		switch reason {
		case sentinelSDKPreferredHit:
			manager.sdkPreferredHits++
		default:
			manager.compatibilityFallbacks++
			manager.turnstileFallbacks++
		}
		manager.lastError = ""
	}
	manager.mu.Unlock()
}

func (manager *SentinelRuntimeManager) recordCompatibility(generation uint64, compatibility *SentinelCompatibilityError) {
	if manager == nil || compatibility == nil {
		return
	}
	program := compatibility.ProgramKind
	if program == "" {
		program = SentinelProgramTurnstile
	}
	operationHash := ""
	if operation := strings.TrimSpace(compatibility.Operation); operation != "" {
		digest := sha256.Sum256([]byte(operation))
		operationHash = hex.EncodeToString(digest[:])
	}
	manager.mu.Lock()
	if manager.cacheGeneration == generation && !manager.closed {
		if strings.HasPrefix(compatibility.Operation, "compatibility_") {
			manager.goVMExtensionFallbacks++
		}
		manager.lastCompatibilityProgram = string(program)
		manager.lastCompatibilityKind = string(compatibility.Kind)
		manager.lastCompatibilityOperationHash = operationHash
	}
	manager.mu.Unlock()
}

func (manager *SentinelRuntimeManager) recordCircuit(generation uint64, hash string) {
	if hash == "" {
		return
	}
	manager.mu.Lock()
	if !manager.generationActiveLocked(generation) {
		manager.mu.Unlock()
		return
	}
	now := manager.now()
	for key, expiresAt := range manager.circuits {
		if !expiresAt.After(now) {
			delete(manager.circuits, key)
		}
	}
	if _, exists := manager.circuits[hash]; !exists && len(manager.circuits) >= sentinelSDKCircuitMax {
		oldestKey := ""
		var oldest time.Time
		for key, expiresAt := range manager.circuits {
			if oldestKey == "" || expiresAt.Before(oldest) {
				oldestKey = key
				oldest = expiresAt
			}
		}
		delete(manager.circuits, oldestKey)
	}
	manager.circuits[hash] = now.Add(sentinelSDKCircuitBreakerTTL)
	manager.lastError = "sentinel_sdk_execute_failed"
	manager.mu.Unlock()
}

func sentinelRuleCircuitKey(hash, rules string) string {
	if hash == "" || rules == "" {
		return hash
	}
	return hash + "\x00" + rules
}

func recordSentinelCircuitForError(manager *SentinelRuntimeManager, ctx context.Context, generation uint64, hash string, err error, rules ...string) {
	if manager == nil || err == nil {
		return
	}
	if ctx != nil && ctx.Err() != nil {
		return
	}
	if errors.Is(err, context.Canceled) {
		return
	}
	var runtimeErr *SentinelRuntimeError
	if errors.As(err, &runtimeErr) && runtimeErr.Code == "sentinel_sdk_busy" {
		return
	}
	manager.recordCircuit(generation, sentinelRuleCircuitKey(hash, sentinelRulesVersion(rules)))
}

func (manager *SentinelRuntimeManager) circuitRetryAfter(hash string, rules ...string) (time.Duration, bool) {
	hash = sentinelRuleCircuitKey(hash, sentinelRulesVersion(rules))
	manager.mu.Lock()
	defer manager.mu.Unlock()
	expiresAt := manager.circuits[hash]
	if expiresAt.IsZero() {
		return 0, false
	}
	now := manager.now()
	if !expiresAt.After(now) {
		delete(manager.circuits, hash)
		return 0, false
	}
	return expiresAt.Sub(now), true
}

func (manager *SentinelRuntimeManager) circuitOpen(hash string) bool {
	_, open := manager.circuitRetryAfter(hash)
	return open
}

func (manager *SentinelRuntimeManager) sourceCircuitRetryAfter(key string) (time.Duration, bool) {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	expiresAt := manager.sourceCircuits[key]
	if expiresAt.IsZero() {
		return 0, false
	}
	now := manager.now()
	if !expiresAt.After(now) {
		delete(manager.sourceCircuits, key)
		return 0, false
	}
	return expiresAt.Sub(now), true
}

func (manager *SentinelRuntimeManager) recordSourceFailure(generation uint64, key string, err error) error {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.cacheGeneration != generation || !manager.config.Enabled || manager.closed {
		return newSentinelRuntimeError("sentinel_sdk_unavailable", 0, errors.New("Sentinel SDK source belongs to a stale runtime generation"))
	}
	now := manager.now()
	for candidate, expiresAt := range manager.sourceCircuits {
		if !expiresAt.After(now) {
			delete(manager.sourceCircuits, candidate)
		}
	}
	if _, exists := manager.sourceCircuits[key]; !exists && len(manager.sourceCircuits) >= sentinelSDKSourceCircuitMax {
		oldestKey := ""
		var oldest time.Time
		for candidate, expiresAt := range manager.sourceCircuits {
			if oldestKey == "" || expiresAt.Before(oldest) {
				oldestKey = candidate
				oldest = expiresAt
			}
		}
		delete(manager.sourceCircuits, oldestKey)
	}
	retryAfter := sentinelSDKCircuitBreakerTTL
	var retryable interface{ RetryAfter() *time.Duration }
	if errors.As(err, &retryable) {
		if value := retryable.RetryAfter(); value != nil && *value >= 0 {
			retryAfter = *value
		}
	}
	expiresAt := now.Add(retryAfter)
	if retryAfter > 0 {
		manager.sourceCircuits[key] = expiresAt
	} else {
		delete(manager.sourceCircuits, key)
	}
	manager.lastError = "sentinel_sdk_download_failed"
	return newSentinelRuntimeError("sentinel_sdk_unavailable", retryAfter, err)
}

func (manager *SentinelRuntimeManager) markPreferred(generation uint64, hash string, program SentinelProgramKind, signature string, rules ...string) {
	if hash == "" || signature == "" {
		return
	}
	manager.mu.Lock()
	if !manager.generationActiveLocked(generation) {
		manager.mu.Unlock()
		return
	}
	now := manager.now()
	for key, expiresAt := range manager.preferred {
		if !expiresAt.After(now) {
			delete(manager.preferred, key)
		}
	}
	key := sentinelPreferredKey{hash: hash, program: program, signature: signature, rules: sentinelRulesVersion(rules)}
	_, exists := manager.preferred[key]
	if !exists && len(manager.preferred) >= sentinelSDKPreferredMax {
		var oldestKey sentinelPreferredKey
		var oldest time.Time
		oldestSet := false
		for candidate, expiresAt := range manager.preferred {
			if !oldestSet || expiresAt.Before(oldest) {
				oldestKey = candidate
				oldest = expiresAt
				oldestSet = true
			}
		}
		delete(manager.preferred, oldestKey)
	}
	if !exists {
		manager.preferred[key] = now.Add(sentinelSDKPreferredTTL)
	}
	for hint, entry := range manager.preferredHints {
		if entry.signature == signature && hint.rules == key.rules {
			entry.candidate = true
			manager.preferredHints[hint] = entry
		}
	}
	manager.hasPreferred.Store(true)
	manager.mu.Unlock()
}

func sentinelRulesVersion(rules []string) string {
	if len(rules) > 0 {
		return rules[0]
	}
	return ""
}

func sentinelPreferredHint(program SentinelProgramKind, dx, requirementsToken string, rules ...string) sentinelPreferredHintKey {
	return sentinelPreferredHintKey{
		rules:              sentinelRulesVersion(rules),
		program:            program,
		dxHash:             sentinelStringFingerprint(dx),
		requirementsHash:   sentinelStringFingerprint(requirementsToken),
		dxLength:           len(dx),
		requirementsLength: len(requirementsToken),
	}
}

func sentinelStringFingerprint(value string) uint64 {
	const (
		offset = uint64(14695981039346656037)
		prime  = uint64(1099511628211)
	)
	hash := offset
	for index := 0; index < len(value); index++ {
		hash ^= uint64(value[index])
		hash *= prime
	}
	return hash
}

func (manager *SentinelRuntimeManager) markPreferredForChallenge(generation uint64, hash string, program SentinelProgramKind, signature, dx, requirementsToken string, rules ...string) {
	if hash == "" || signature == "" || dx == "" || requirementsToken == "" {
		return
	}
	manager.markPreferred(generation, hash, program, signature, rules...)
	manager.cacheChallengeSignature(generation, program, signature, dx, requirementsToken, true, rules...)
}

func (manager *SentinelRuntimeManager) cacheChallengeSignature(generation uint64, program SentinelProgramKind, signature, dx, requirementsToken string, candidate bool, rules ...string) {
	if signature == "" || dx == "" || requirementsToken == "" {
		return
	}
	hint := sentinelPreferredHint(program, dx, requirementsToken, rules...)
	manager.mu.Lock()
	if !manager.generationActiveLocked(generation) {
		manager.mu.Unlock()
		return
	}
	now := manager.now()
	for key, entry := range manager.preferredHints {
		if !entry.expiresAt.After(now) {
			delete(manager.preferredHints, key)
		}
	}
	entry, exists := manager.preferredHints[hint]
	if !exists && len(manager.preferredHints) >= sentinelSDKPreferredMax {
		var oldestKey sentinelPreferredHintKey
		var oldest time.Time
		oldestSet := false
		for candidate, entry := range manager.preferredHints {
			if !oldestSet || entry.expiresAt.Before(oldest) {
				oldestKey = candidate
				oldest = entry.expiresAt
				oldestSet = true
			}
		}
		delete(manager.preferredHints, oldestKey)
	}
	if exists {
		entry.signature = signature
		entry.candidate = entry.candidate || candidate
		manager.preferredHints[hint] = entry
	} else {
		manager.preferredHints[hint] = sentinelPreferredHintEntry{
			signature: signature,
			expiresAt: now.Add(sentinelSDKPreferredTTL),
			candidate: candidate,
		}
	}
	manager.mu.Unlock()
}

func (manager *SentinelRuntimeManager) preferredChallengeSignature(program SentinelProgramKind, dx, requirementsToken string, rules ...string) (string, bool, bool) {
	if dx == "" || requirementsToken == "" {
		return "", false, false
	}
	hint := sentinelPreferredHint(program, dx, requirementsToken, rules...)
	manager.mu.Lock()
	defer manager.mu.Unlock()
	entry := manager.preferredHints[hint]
	if entry.expiresAt.After(manager.now()) {
		return entry.signature, entry.candidate, true
	}
	delete(manager.preferredHints, hint)
	return "", false, false
}

func (manager *SentinelRuntimeManager) isPreferred(hash string, program SentinelProgramKind, signature string, rules ...string) bool {
	if hash == "" || signature == "" {
		return false
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	now := manager.now()
	for candidate, expiresAt := range manager.preferred {
		if !expiresAt.After(now) {
			delete(manager.preferred, candidate)
		}
	}
	key := sentinelPreferredKey{hash: hash, program: program, signature: signature, rules: sentinelRulesVersion(rules)}
	expiresAt := manager.preferred[key]
	if expiresAt.After(now) {
		return true
	}
	delete(manager.preferred, key)
	if len(manager.preferred) == 0 {
		manager.hasPreferred.Store(false)
	}
	return false
}

func (manager *SentinelRuntimeManager) hasActivePreferred() bool {
	if manager == nil || !manager.hasPreferred.Load() {
		return false
	}
	manager.mu.Lock()
	now := manager.now()
	for key, expiresAt := range manager.preferred {
		if !expiresAt.After(now) {
			delete(manager.preferred, key)
		}
	}
	active := len(manager.preferred) > 0
	manager.hasPreferred.Store(active)
	manager.mu.Unlock()
	return active
}
