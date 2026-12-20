package executor

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxypool"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// ScheduleUnauthorizedRecoveryReconcile rechecks the bounded historical
// session-expired backlog after startup or a relevant configuration change.
func (e *ChatGPTWebExecutor) ScheduleUnauthorizedRecoveryReconcile() {
	e.scheduleBackgroundReloginReconcile(false)
}

func (e *ChatGPTWebExecutor) scheduleBackgroundReloginBackpressureReconcile() {
	e.scheduleBackgroundReloginReconcile(true)
}

func (e *ChatGPTWebExecutor) scheduleBackgroundReloginReconcile(backpressuredOnly bool) {
	if e == nil || e.manager == nil || !e.AutoReloginEnabled() || e.backgroundQueue == nil {
		return
	}
	e.backgroundMu.Lock()
	if e.closed {
		e.backgroundMu.Unlock()
		return
	}
	e.reloginReconcileRequested = true
	if !backpressuredOnly {
		e.reloginReconcileFull = true
	}
	if e.reloginReconcilePending {
		e.backgroundMu.Unlock()
		return
	}
	e.reloginReconcilePending = true
	e.reloginWG.Add(1)
	e.backgroundMu.Unlock()
	go func() {
		defer e.reloginWG.Done()
		for {
			e.backgroundMu.Lock()
			if e.closed {
				e.reloginReconcilePending = false
				e.reloginReconcileRequested = false
				e.reloginReconcileFull = false
				e.backgroundMu.Unlock()
				return
			}
			full := e.reloginReconcileFull
			e.reloginReconcileRequested = false
			e.reloginReconcileFull = false
			e.backgroundMu.Unlock()

			e.reconcileBackgroundRelogins(!full)

			e.backgroundMu.Lock()
			if !e.reloginReconcileRequested {
				e.reloginReconcilePending = false
				e.backgroundMu.Unlock()
				return
			}
			e.backgroundMu.Unlock()
		}
	}()
}

func (e *ChatGPTWebExecutor) reconcileBackgroundRelogins(backpressuredOnly bool) {
	ctx := e.lifecycleContext()
	auths := e.manager.ChatGPTWebAuths()
	candidates := make([]*cliproxyauth.Auth, 0)
	pending := make([]*cliproxyauth.Auth, 0)
	eligible := int64(0)
	blockedByMethod := int64(0)
	cooling := int64(0)
	exhausted := int64(0)
	now := e.currentTime()
	for _, auth := range auths {
		if auth == nil {
			continue
		}
		if auth.LifecycleState() == cliproxyauth.LifecycleStateReloginPending {
			credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
			if errCredential != nil || !e.credentialCanRelogin(credential) {
				blockedByMethod++
				continue
			}
			pending = append(pending, auth)
			continue
		}
		if backpressuredOnly || auth.LifecycleState() != cliproxyauth.LifecycleStateReauthRequired {
			continue
		}
		reason := chatGPTWebLifecycleReason(auth)
		if reason == "auto_relogin_exhausted" {
			exhausted++
			continue
		}
		if reason != "session_expired" {
			continue
		}
		if auth.NextRetryAfter.After(now) {
			cooling++
			continue
		}
		credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
		if errCredential != nil || !e.credentialCanRelogin(credential) {
			blockedByMethod++
			continue
		}
		eligible++
		candidates = append(candidates, auth)
	}
	remainingEligible := eligible
	if !backpressuredOnly {
		e.backgroundQueue.historicalBlockedByMethod.Store(blockedByMethod)
		e.backgroundQueue.historicalCooling.Store(cooling)
		e.backgroundQueue.historicalExhausted.Store(exhausted)
		defer func() {
			e.backgroundQueue.historicalEligible.Store(remainingEligible)
		}()
	}
	for _, auth := range candidates {
		if ctx.Err() != nil {
			return
		}
		result := e.syncUnauthorizedRecovery(ctx, auth)
		if result == chatGPTWebReloginEnqueueAccepted || result == chatGPTWebReloginEnqueueDeduplicated {
			remainingEligible--
		}
		if result == chatGPTWebReloginEnqueueBackpressured {
			return
		}
	}
	for _, auth := range pending {
		if ctx.Err() != nil {
			return
		}
		if e.triggerBackgroundRelogin(auth) == chatGPTWebReloginEnqueueBackpressured {
			return
		}
	}
}

// ReloginCurrent performs a synchronous re-login and conditionally installs
// the result. It is used by management actions and background re-login.
func (e *ChatGPTWebExecutor) ReloginCurrent(ctx context.Context, expected *cliproxyauth.Auth) (*cliproxyauth.Auth, bool, error) {
	return e.reloginCurrentWithMode(ctx, expected, false)
}

func (e *ChatGPTWebExecutor) reloginCurrentWithMode(ctx context.Context, expected *cliproxyauth.Auth, background bool) (*cliproxyauth.Auth, bool, error) {
	if e == nil || e.manager == nil || e.authService == nil || expected == nil {
		return nil, false, errors.New("chatgpt web re-login is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	var promoted *chatGPTWebReloginQueueTask
	if !background && e.backgroundQueue != nil {
		promoted = e.backgroundQueue.promote(expected)
		if promoted != nil {
			defer e.backgroundQueue.restore(promoted)
		}
	}
	expected = cloneChatGPTWebAuth(expected)
	flight, errFlight := e.joinReloginFlight(ctx, expected, background)
	if errFlight != nil {
		return nil, false, errFlight
	}
	select {
	case <-flight.done:
		e.releaseReloginWaiter(flight, background)
	case <-ctx.Done():
		if e.releaseReloginWaiter(flight, background) {
			flight.cancel()
		}
		return nil, false, ctx.Err()
	}
	result := flight.result
	return cloneChatGPTWebAuth(result.auth), result.current, result.err
}

func (e *ChatGPTWebExecutor) joinReloginFlight(ctx context.Context, expected *cliproxyauth.Auth, background bool) (*chatGPTWebReloginFlight, error) {
	key := chatGPTWebReloginGenerationKey(expected)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		e.reloginMu.Lock()
		if flight := e.reloginFlights[key]; flight != nil {
			if flight.canceling {
				done := flight.done
				e.reloginMu.Unlock()
				select {
				case <-done:
					continue
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-e.lifecycleContext().Done():
					return nil, context.Canceled
				}
			}
			flight.waiters++
			if !background {
				flight.manualWaiters++
				signalReloginModeChange(flight)
			}
			e.reloginMu.Unlock()
			return flight, nil
		}
		if !e.beginReloginWorker() {
			e.reloginMu.Unlock()
			return nil, context.Canceled
		}
		flightCtx, cancel := context.WithCancel(e.lifecycleContext())
		flightCtx = chatgptwebauth.WithTLSOptions(flightCtx, e.chatGPTWebTLSOptions(ctx))
		flight := &chatGPTWebReloginFlight{
			key:         key,
			done:        make(chan struct{}),
			cancel:      cancel,
			waiters:     1,
			modeChanged: make(chan struct{}, 1),
		}
		if !background {
			flight.manualWaiters = 1
		}
		if e.reloginFlights == nil {
			e.reloginFlights = make(map[string]*chatGPTWebReloginFlight)
		}
		e.reloginFlights[key] = flight
		e.reloginMu.Unlock()
		go func() {
			defer e.reloginWG.Done()
			e.runReloginFlight(flightCtx, expected, flight)
		}()
		return flight, nil
	}
}

func (e *ChatGPTWebExecutor) beginReloginWorker() bool {
	e.backgroundMu.Lock()
	defer e.backgroundMu.Unlock()
	if e.closed {
		return false
	}
	e.reloginWG.Add(1)
	return true
}

func (e *ChatGPTWebExecutor) runReloginFlight(ctx context.Context, expected *cliproxyauth.Auth, flight *chatGPTWebReloginFlight) {
	defer flight.cancel()
	ctx, release, active := expected.BeginRuntimeExecution(ctx)
	result := chatGPTWebReloginResult{err: context.Canceled}
	if active {
		updated, current, errRelogin := e.reloginCurrent(ctx, expected, flight)
		result = chatGPTWebReloginResult{auth: updated, current: current, err: errRelogin}
		release()
	} else if latest, ok := e.manager.GetByID(expected.ID); !ok ||
		chatGPTWebReloginGenerationKey(latest) != chatGPTWebReloginGenerationKey(expected) {
		result = chatGPTWebReloginResult{
			auth: cloneChatGPTWebAuth(latest),
			err:  chatgptwebauth.ErrCredentialSuperseded,
		}
	}

	e.reloginMu.Lock()
	if flight.restartBackground && errors.Is(result.err, context.Canceled) {
		result.err = errChatGPTWebReloginOwnershipChanged
	}
	flight.result = result
	flight.completed = true
	if flight.waiters == 0 && e.reloginFlights[flight.key] == flight {
		delete(e.reloginFlights, flight.key)
	}
	close(flight.done)
	e.reloginMu.Unlock()
}

// releaseReloginWaiter reports whether the released waiter was the final
// owner of a still-running acquisition.
func (e *ChatGPTWebExecutor) releaseReloginWaiter(flight *chatGPTWebReloginFlight, background bool) bool {
	e.reloginMu.Lock()
	defer e.reloginMu.Unlock()
	if flight == nil || flight.waiters == 0 {
		return false
	}
	flight.waiters--
	if !background && flight.manualWaiters > 0 {
		flight.manualWaiters--
		signalReloginModeChange(flight)
	}
	lastWaiter := flight.waiters == 0 && !flight.completed
	manualOwnerReleased := !flight.completed && flight.waiters > 0 &&
		flight.manualWaiters == 0 && flight.mode == chatGPTWebReloginModeManual
	shouldCancel := lastWaiter || manualOwnerReleased
	if shouldCancel {
		flight.canceling = true
		flight.restartBackground = manualOwnerReleased
	}
	if flight.waiters == 0 && flight.completed && e.reloginFlights[flight.key] == flight {
		delete(e.reloginFlights, flight.key)
	}
	return shouldCancel
}

func signalReloginModeChange(flight *chatGPTWebReloginFlight) {
	if flight == nil || flight.modeChanged == nil {
		return
	}
	select {
	case flight.modeChanged <- struct{}{}:
	default:
	}
}

func (e *ChatGPTWebExecutor) runBackgroundRelogin(expected *cliproxyauth.Auth) {
	if e == nil || expected == nil {
		return
	}
	task := &chatGPTWebReloginQueueTask{
		authID:        strings.TrimSpace(expected.ID),
		instanceID:    strings.TrimSpace(expected.RuntimeInstanceID()),
		generationKey: chatGPTWebReloginGenerationKey(expected),
		attempt:       1,
		dueAt:         e.currentTime(),
		heapIndex:     -1,
	}
	if task.authID == "" || task.generationKey == "" {
		return
	}
	ctx := e.lifecycleContext()
	for {
		if !e.executeBackgroundReloginTask(ctx, task) {
			return
		}
		delay := task.dueAt.Sub(e.currentTime())
		if delay <= 0 {
			continue
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			stopChatGPTWebReloginTimer(timer)
			return
		case <-timer.C:
		}
	}
}

func (e *ChatGPTWebExecutor) executeBackgroundReloginTask(ctx context.Context, task *chatGPTWebReloginQueueTask) bool {
	current, pending := e.backgroundReloginTaskCurrent(task)
	if !pending {
		return false
	}
	credential, errCredential := chatgptwebauth.ParseCredential(current.Metadata)
	if errCredential != nil || !e.credentialCanRelogin(credential) {
		return false
	}
	_, _, errRelogin := e.reloginCurrentWithMode(ctx, current, true)
	if errRelogin == nil {
		if e.backgroundQueue != nil {
			e.backgroundQueue.succeeded.Add(1)
		}
		return false
	}
	if e.backgroundQueue != nil {
		e.backgroundQueue.failed.Add(1)
		if chatgptwebauth.IsLifecycleState(errRelogin, chatgptwebauth.LifecycleDead) {
			e.backgroundQueue.dead.Add(1)
		}
	}
	current, pending = e.backgroundReloginTaskCurrent(task)
	if !pending {
		return false
	}
	if !chatGPTWebBackgroundReloginRetryable(errRelogin) {
		logChatGPTWebBackgroundReloginFailure(current, errRelogin)
		return false
	}
	policy := config.ChatGPTWebConfig{}.ResolvedAutoRelogin()
	if cfg := e.configSnapshot(); cfg != nil {
		policy = cfg.ChatGPTWeb.ResolvedAutoRelogin()
	}
	maxAttempts := policy.MaxRetries + 1
	if task.attempt >= maxAttempts {
		logChatGPTWebBackgroundReloginFailure(current, errRelogin)
		e.markBackgroundReloginExhausted(ctx, current, errRelogin)
		if e.backgroundQueue != nil {
			e.backgroundQueue.exhausted.Add(1)
		}
		return false
	}
	if task.attempt%chatGPTWebBackgroundReloginLogInterval == 0 {
		logChatGPTWebBackgroundReloginFailure(current, errRelogin)
	}
	task.dueAt = e.currentTime().Add(e.backgroundReloginDelay(task.attempt, policy.JitterPercent))
	task.attempt++
	return true
}

func (e *ChatGPTWebExecutor) backgroundReloginTaskCurrent(task *chatGPTWebReloginQueueTask) (*cliproxyauth.Auth, bool) {
	if e == nil || task == nil || !e.AutoReloginEnabled() || e.manager == nil {
		return nil, false
	}
	current, ok := e.manager.GetByID(task.authID)
	if !ok || current == nil || current.RuntimeInstanceRetired() ||
		current.LifecycleState() != cliproxyauth.LifecycleStateReloginPending ||
		chatGPTWebReloginGenerationKey(current) != task.generationKey {
		return current, false
	}
	if task.instanceID != "" && current.RuntimeInstanceID() != task.instanceID {
		return current, false
	}
	return current, true
}

func (e *ChatGPTWebExecutor) backgroundReloginTaskPending(task *chatGPTWebReloginQueueTask) bool {
	_, pending := e.backgroundReloginTaskCurrent(task)
	return pending
}

func (e *ChatGPTWebExecutor) markBackgroundReloginExhausted(ctx context.Context, expected *cliproxyauth.Auth, cause error) {
	if e == nil || e.manager == nil || expected == nil {
		return
	}
	updated := expected.Clone()
	setChatGPTWebLifecycle(updated, cliproxyauth.LifecycleStateReauthRequired, "auto_relogin_exhausted", e.currentTime())
	chatgptwebauth.RecordLifecycleFailure(updated.Metadata, cause)
	updated.LastError = cliproxyauth.NewProviderError(updated, cause)
	persistCtx := context.Background()
	if ctx != nil {
		persistCtx = context.WithoutCancel(ctx)
	}
	// Keep the final recovery error instead of carrying the original request's
	// runtime error forward. The terminal lifecycle remains non-selectable.
	_, current, errUpdate := e.manager.UpdateIfCurrent(cliproxyauth.WithSkipStateCarryForward(persistCtx), expected, updated)
	if errUpdate != nil {
		log.WithFields(log.Fields{
			"auth_id":    expected.ID,
			"error_code": "auto_relogin_exhausted",
		}).WithError(errUpdate).Warn("chatgpt web auto re-login exhaustion could not be persisted")
		return
	}
	if current {
		log.WithFields(log.Fields{
			"auth_id":    expected.ID,
			"error_code": "auto_relogin_exhausted",
		}).Warn("chatgpt web auto re-login retries exhausted")
	}
}

func (e *ChatGPTWebExecutor) acquireReloginExecution(ctx context.Context, expected *cliproxyauth.Auth, flight *chatGPTWebReloginFlight) (background bool, release func(), ready bool) {
	slots := e.reloginSlots
	if slots == nil {
		slots = chatGPTWebBackgroundReloginSlots
	}
	for {
		e.reloginMu.Lock()
		if flight == nil || flight.canceling || flight.completed {
			e.reloginMu.Unlock()
			return false, nil, false
		}
		if flight.manualWaiters > 0 {
			flight.mode = chatGPTWebReloginModeManual
			e.reloginMu.Unlock()
			return false, nil, true
		}
		if queueWorker, _ := ctx.Value(chatGPTWebReloginQueueWorkerContextKey{}).(bool); queueWorker {
			flight.mode = chatGPTWebReloginModeBackground
			e.reloginMu.Unlock()
			if e.reloginSlotAcquired != nil {
				e.reloginSlotAcquired()
			}
			return true, func() {}, true
		}
		e.reloginMu.Unlock()
		if !e.backgroundReloginPending(expected) {
			return false, nil, false
		}
		select {
		case slots <- struct{}{}:
			e.reloginMu.Lock()
			if flight.canceling || flight.completed {
				e.reloginMu.Unlock()
				<-slots
				return false, nil, false
			}
			if flight.manualWaiters > 0 {
				flight.mode = chatGPTWebReloginModeManual
				e.reloginMu.Unlock()
				<-slots
				return false, nil, true
			}
			flight.mode = chatGPTWebReloginModeBackground
			e.reloginMu.Unlock()
			if e.reloginSlotAcquired != nil {
				e.reloginSlotAcquired()
			}
			return true, func() { <-slots }, true
		case <-ctx.Done():
			return false, nil, false
		case <-flight.modeChanged:
		}
	}
}

func (e *ChatGPTWebExecutor) backgroundReloginPending(expected *cliproxyauth.Auth) bool {
	if e == nil || !e.AutoReloginEnabled() || e.manager == nil || expected == nil || expected.RuntimeInstanceRetired() {
		return false
	}
	current, ok := e.manager.GetByID(expected.ID)
	return ok && current.LifecycleState() == cliproxyauth.LifecycleStateReloginPending && chatGPTWebReloginGenerationKey(current) == chatGPTWebReloginGenerationKey(expected)
}

func (e *ChatGPTWebExecutor) backgroundReloginDelay(attempt, jitterPercent int) time.Duration {
	delay := chatGPTWebBackgroundReloginBackoff(attempt)
	if e != nil && e.reloginBackoff != nil {
		delay = e.reloginBackoff(attempt)
	}
	return chatGPTWebJitterDuration(delay, jitterPercent, rand.Reader)
}

func chatGPTWebBackgroundReloginBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if attempt > 12 {
		attempt = 12
	}
	delay := 100 * time.Millisecond * time.Duration(1<<(attempt-1))
	if delay > chatGPTWebBackgroundReloginMaxBackoff {
		return chatGPTWebBackgroundReloginMaxBackoff
	}
	return delay
}

func chatGPTWebJitterDuration(delay time.Duration, percent int, source io.Reader) time.Duration {
	if delay <= 0 || percent <= 0 || source == nil {
		return delay
	}
	maxJitter := delay * time.Duration(percent) / 100
	if maxJitter <= 0 {
		return delay
	}
	var random [8]byte
	if _, err := io.ReadFull(source, random[:]); err != nil {
		return delay
	}
	span := uint64(maxJitter)*2 + 1
	offset := time.Duration(binary.BigEndian.Uint64(random[:])%span) - maxJitter
	return delay + offset
}

func chatGPTWebBackgroundReloginRetryable(err error) bool {
	if errors.Is(err, errChatGPTWebReloginOwnershipChanged) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if chatgptwebauth.IsRetryable(err) {
		return true
	}
	var unavailable *proxypool.UnavailableError
	return errors.As(err, &unavailable)
}

func logChatGPTWebBackgroundReloginFailure(auth *cliproxyauth.Auth, err error) {
	code := chatGPTWebErrorCode(err)
	fields := log.Fields{"error_code": code}
	if auth != nil {
		fields["auth_id"] = auth.ID
		if resultError := cliproxyauth.NewProviderError(auth, err); resultError != nil && resultError.Diagnostic != nil {
			for key, value := range helps.ChatGPTWebDiagnosticLogFields(resultError.Diagnostic) {
				fields[key] = value
			}
		}
	}
	log.WithFields(fields).Warn("chatgpt web background re-login failed")
}
