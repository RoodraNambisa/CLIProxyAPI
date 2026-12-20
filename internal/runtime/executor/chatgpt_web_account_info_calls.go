package executor

import (
	"context"
	"errors"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

type chatGPTWebAccountInfoCall struct {
	ctx                   context.Context
	cancel                context.CancelFunc
	done                  chan struct{}
	authID                string
	authInstanceID        string
	runtimeKey            string
	epoch                 uint64
	outcome               chatGPTWebAccountInfoOutcome
	waiters               int
	accepting             bool
	completed             bool
	force                 bool
	checkFresh            bool
	manualLifecycleBypass bool
	retryAttempt          int
	retryAt               time.Time
}

type chatGPTWebAccountInfoPersistenceContextKey struct{}

type chatGPTWebAccountInfoManualLifecycleBypassContextKey struct{}

func (call *chatGPTWebAccountInfoCall) key() string {
	if call == nil {
		return ""
	}
	if strings.TrimSpace(call.runtimeKey) != "" {
		return call.runtimeKey
	}
	return chatGPTWebAccountInfoAuthInstanceKey(call.authID, call.authInstanceID)
}

func chatGPTWebAccountInfoManualLifecycleBypass(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	allowed, _ := ctx.Value(chatGPTWebAccountInfoManualLifecycleBypassContextKey{}).(bool)
	return allowed
}

func (runtime *chatGPTWebAccountInfoRuntime) execute(work chatGPTWebAccountInfoWork) chatGPTWebAccountInfoOutcome {
	if work.epoch == 0 {
		runtime.mu.Lock()
		work.epoch = runtime.currentAuthEpochLocked(work.target)
		runtime.mu.Unlock()
	}
	call, owner, immediate := runtime.prepareAccountInfoExecution(work)
	if immediate != nil {
		return *immediate
	}
	return runtime.waitForAccountInfoCall(work, call, owner)
}

func (runtime *chatGPTWebAccountInfoRuntime) prepareAccountInfoExecution(
	work chatGPTWebAccountInfoWork,
) (*chatGPTWebAccountInfoCall, bool, *chatGPTWebAccountInfoOutcome) {
	if runtime == nil || runtime.executor == nil {
		outcome := chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultFailed, errorCode: "credential_unavailable"}
		return nil, false, &outcome
	}
	if runtime.taskCanceled(work.taskID) {
		runtime.pruneCompletedAccountInfoCalls()
		outcome := chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultCanceled, errorCode: "canceled"}
		return nil, false, &outcome
	}
	if call := runtime.acquireCompletedAccountInfoCall(work); call != nil {
		return call, false, nil
	}
	if !work.force {
		if outcome, fresh := runtime.executor.cachedChatGPTWebAccountInfoOutcomeForInstance(
			work.target.AuthID,
			work.target.AuthInstanceID,
		); fresh {
			if call := runtime.acquireCompletedAccountInfoCall(work); call != nil {
				return call, false, nil
			}
			return nil, false, &outcome
		}
	}
	call, owner := runtime.acquireAccountInfoCall(work)
	if call == nil {
		outcome := chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultCanceled, errorCode: "canceled"}
		return nil, false, &outcome
	}
	return call, owner, nil
}

func (runtime *chatGPTWebAccountInfoRuntime) waitForAccountInfoCall(
	work chatGPTWebAccountInfoWork,
	call *chatGPTWebAccountInfoCall,
	owner bool,
) chatGPTWebAccountInfoOutcome {
	if call == nil {
		return chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultCanceled, errorCode: "canceled"}
	}
	waitContext := runtime.workContext(work)
	select {
	case <-call.done:
		outcome, _ := runtime.releaseAccountInfoCall(call, false, work.attempt)
		return outcome
	default:
	}
	select {
	case <-waitContext.Done():
		outcome, waitForCompletion := runtime.releaseAccountInfoCall(call, true, work.attempt)
		if owner || waitForCompletion {
			<-call.done
			outcome = runtime.accountInfoCallOutcome(call)
		}
		outcome.status = chatgptwebauth.AccountInfoResultCanceled
		outcome.errorCode = "canceled"
		outcome.retryable = false
		outcome.retryAt = time.Time{}
		return outcome
	case <-call.done:
		outcome, _ := runtime.releaseAccountInfoCall(call, false, work.attempt)
		return outcome
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) accountInfoCallOutcome(
	call *chatGPTWebAccountInfoCall,
) chatGPTWebAccountInfoOutcome {
	if runtime == nil || call == nil {
		return chatGPTWebAccountInfoOutcome{}
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	return call.outcome
}

func (runtime *chatGPTWebAccountInfoRuntime) workContext(work chatGPTWebAccountInfoWork) context.Context {
	if runtime == nil {
		return context.Background()
	}
	baseContext := runtime.ctx
	if baseContext == nil {
		baseContext = context.Background()
	}
	if work.taskID == "" {
		return baseContext
	}
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	task := runtime.tasks[work.taskID]
	if task == nil || task.ctx == nil {
		return baseContext
	}
	return task.ctx
}

func (runtime *chatGPTWebAccountInfoRuntime) acquireAccountInfoCall(work chatGPTWebAccountInfoWork) (*chatGPTWebAccountInfoCall, bool) {
	authID := work.target.AuthID
	if runtime == nil || strings.TrimSpace(authID) == "" {
		return nil, false
	}
	authID = strings.TrimSpace(authID)
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	for {
		runtime.mu.Lock()
		if runtime.closed || !runtime.workEpochCurrentLocked(work) {
			runtime.mu.Unlock()
			return nil, false
		}
		if runtime.calls == nil {
			runtime.calls = make(map[string]*chatGPTWebAccountInfoCall)
		}
		if call := runtime.calls[runtimeKey]; call != nil {
			if call.accepting && call.epoch == work.epoch && accountInfoCallSatisfiesWork(call, work) {
				call.force = call.force || work.force
				call.includeRetryAttempt(work.attempt)
				call.waiters++
				runtime.mu.Unlock()
				return call, false
			}
			if !call.completed {
				done := call.done
				runtime.mu.Unlock()
				select {
				case <-done:
					continue
				case <-runtime.workContext(work).Done():
					return nil, false
				}
			}
			if runtime.calls[runtimeKey] == call {
				delete(runtime.calls, runtimeKey)
			}
		}
		baseContext := runtime.ctx
		if baseContext == nil {
			baseContext = context.Background()
		}
		timeout := chatgptwebauth.DefaultAcquisitionTimeout
		if runtime.executor != nil && runtime.executor.accountInfoTimeout > 0 {
			timeout = runtime.executor.accountInfoTimeout
		}
		callContext, cancel := newChatGPTWebAccountInfoCallContext(baseContext, timeout)
		call := &chatGPTWebAccountInfoCall{
			ctx: callContext,
		}
		runtime.initializeAccountInfoCallLocked(call, work, cancel)
		runtime.mu.Unlock()
		go runtime.runAccountInfoCall(call)
		return call, true
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) acquireOrCreateAccountInfoCallLocked(
	work chatGPTWebAccountInfoWork,
) (*chatGPTWebAccountInfoCall, bool) {
	authID := strings.TrimSpace(work.target.AuthID)
	if runtime == nil ||
		runtime.closed ||
		authID == "" ||
		!runtime.workEpochCurrentLocked(work) {
		return nil, false
	}
	if runtime.calls == nil {
		runtime.calls = make(map[string]*chatGPTWebAccountInfoCall)
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	call := runtime.calls[runtimeKey]
	if call != nil {
		if call.accepting &&
			call.epoch == work.epoch &&
			accountInfoCallSatisfiesWork(call, work) {
			call.force = call.force || work.force
			call.includeRetryAttempt(work.attempt)
			call.waiters++
			return call, false
		}
		if !call.completed {
			return nil, false
		}
		if runtime.calls[runtimeKey] == call {
			delete(runtime.calls, runtimeKey)
		}
	}
	baseContext := runtime.ctx
	if baseContext == nil {
		baseContext = context.Background()
	}
	timeout := chatgptwebauth.DefaultAcquisitionTimeout
	if runtime.executor != nil && runtime.executor.accountInfoTimeout > 0 {
		timeout = runtime.executor.accountInfoTimeout
	}
	callContext, cancel := newChatGPTWebAccountInfoCallContext(baseContext, timeout)
	call = &chatGPTWebAccountInfoCall{ctx: callContext}
	runtime.initializeAccountInfoCallLocked(call, work, cancel)
	return call, true
}

func newChatGPTWebAccountInfoCallContext(
	baseContext context.Context,
	timeout time.Duration,
) (context.Context, context.CancelFunc) {
	if baseContext == nil {
		baseContext = context.Background()
	}
	persistContext, cancelPersist := context.WithCancel(baseContext)
	acquisitionBase := context.WithValue(
		baseContext,
		chatGPTWebAccountInfoPersistenceContextKey{},
		persistContext,
	)
	acquisitionContext, cancelAcquisition := context.WithTimeout(acquisitionBase, timeout)
	return acquisitionContext, func() {
		cancelAcquisition()
		cancelPersist()
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) initializeAccountInfoCallLocked(
	call *chatGPTWebAccountInfoCall,
	work chatGPTWebAccountInfoWork,
	cancel context.CancelFunc,
) {
	call.cancel = cancel
	call.done = make(chan struct{})
	call.authID = strings.TrimSpace(work.target.AuthID)
	call.authInstanceID = strings.TrimSpace(work.target.AuthInstanceID)
	call.runtimeKey = chatGPTWebAccountInfoTargetKey(work.target)
	call.epoch = work.epoch
	call.waiters = 1
	call.accepting = true
	call.force = work.force
	call.checkFresh = !work.force
	call.manualLifecycleBypass = work.manualLifecycleBypass
	call.retryAttempt = work.attempt
	runtime.calls[call.runtimeKey] = call
	runtime.wg.Add(1)
}

func (runtime *chatGPTWebAccountInfoRuntime) acquireCompletedAccountInfoCall(
	work chatGPTWebAccountInfoWork,
) *chatGPTWebAccountInfoCall {
	if runtime == nil {
		return nil
	}
	runtimeKey := chatGPTWebAccountInfoTargetKey(work.target)
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	call := runtime.calls[runtimeKey]
	if call == nil || !call.completed {
		return nil
	}
	if !call.accepting || call.epoch != work.epoch || !accountInfoCallSatisfiesWork(call, work) {
		if call.waiters == 0 && runtime.calls[runtimeKey] == call {
			delete(runtime.calls, runtimeKey)
		}
		return nil
	}
	call.force = call.force || work.force
	call.includeRetryAttempt(work.attempt)
	call.waiters++
	return call
}

func (runtime *chatGPTWebAccountInfoRuntime) runAccountInfoCall(call *chatGPTWebAccountInfoCall) {
	defer runtime.wg.Done()
	if call.checkFresh {
		if outcome, fresh := runtime.executor.cachedChatGPTWebAccountInfoOutcomeForInstance(
			call.authID,
			call.authInstanceID,
		); fresh {
			runtime.mu.Lock()
			if !call.force {
				runtime.completeAccountInfoCallLocked(call, outcome)
				runtime.mu.Unlock()
				call.cancel()
				return
			}
			runtime.mu.Unlock()
		}
	}
	runtime.mu.Lock()
	attempt := call.retryAttempt
	runtime.mu.Unlock()
	callContext := withChatGPTWebAccountInfoDiagnosticContext(call.ctx, "", attempt)
	if call.manualLifecycleBypass {
		callContext = context.WithValue(
			callContext,
			chatGPTWebAccountInfoManualLifecycleBypassContextKey{},
			true,
		)
	}
	outcome := runtime.executor.refreshChatGPTWebAccountInfoForInstance(
		callContext,
		call.authID,
		call.authInstanceID,
		true,
	)
	runtime.mu.Lock()
	runtime.completeAccountInfoCallLocked(call, outcome)
	runtime.mu.Unlock()
	call.cancel()
}

func (runtime *chatGPTWebAccountInfoRuntime) completeAccountInfoCallLocked(
	call *chatGPTWebAccountInfoCall,
	outcome chatGPTWebAccountInfoOutcome,
) {
	if call == nil || call.completed {
		return
	}
	call.outcome = outcome
	call.completed = true
	callKey := call.key()
	if runtime.calls[callKey] == call && !runtime.queuedAccountInfoWorkCanJoinCallLocked(call) {
		delete(runtime.calls, callKey)
	}
	close(call.done)
}

func accountInfoCallSatisfiesWork(
	call *chatGPTWebAccountInfoCall,
	work chatGPTWebAccountInfoWork,
) bool {
	if call == nil {
		return false
	}
	if work.manualLifecycleBypass && !call.manualLifecycleBypass {
		return false
	}
	if !call.completed {
		return true
	}
	return !work.force ||
		call.force ||
		call.outcome.status != chatgptwebauth.AccountInfoResultFresh
}

func (call *chatGPTWebAccountInfoCall) includeRetryAttempt(attempt int) {
	if call != nil && attempt > call.retryAttempt {
		call.retryAttempt = attempt
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) queuedAccountInfoWorkCanJoinCallLocked(
	call *chatGPTWebAccountInfoCall,
) bool {
	if runtime == nil || call == nil {
		return false
	}
	callKey := call.key()
	if (runtime.queuedByTarget == nil || runtime.queuedIndicesByTarget == nil) && runtime.queueLengthLocked() > 0 {
		runtime.rebuildQueuedTargetsLocked()
	}
	canJoin := false
	for index := range runtime.queuedIndicesByTarget[callKey] {
		if index < runtime.queueHead || index >= len(runtime.queue) {
			continue
		}
		work := runtime.queue[index]
		if chatGPTWebAccountInfoTargetKey(work.target) == callKey &&
			work.epoch == call.epoch &&
			accountInfoCallSatisfiesWork(call, work) {
			call.includeRetryAttempt(work.attempt)
			canJoin = true
		}
	}
	return canJoin
}

func (runtime *chatGPTWebAccountInfoRuntime) pruneCompletedAccountInfoCalls() {
	if runtime == nil {
		return
	}
	runtime.mu.Lock()
	runtime.pruneCompletedAccountInfoCallsLocked()
	runtime.mu.Unlock()
}

func (runtime *chatGPTWebAccountInfoRuntime) pruneCompletedAccountInfoCallsLocked() {
	for key, call := range runtime.calls {
		if call != nil &&
			call.completed &&
			call.waiters == 0 &&
			!runtime.queuedAccountInfoWorkCanJoinCallLocked(call) {
			delete(runtime.calls, key)
		}
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) releaseAccountInfoCall(
	call *chatGPTWebAccountInfoCall,
	canceled bool,
	attempt int,
) (chatGPTWebAccountInfoOutcome, bool) {
	if runtime == nil || call == nil {
		return chatGPTWebAccountInfoOutcome{status: chatgptwebauth.AccountInfoResultCanceled, errorCode: "canceled"}, false
	}
	runtime.mu.Lock()
	if call.waiters > 0 {
		call.waiters--
	}
	waitForCompletion := canceled && call.waiters == 0 && !call.completed
	if waitForCompletion {
		call.accepting = false
		call.cancel()
	}
	if call.completed &&
		call.waiters == 0 &&
		runtime.calls[call.key()] == call &&
		!runtime.queuedAccountInfoWorkCanJoinCallLocked(call) {
		delete(runtime.calls, call.key())
	}
	outcome := call.outcome
	if !canceled && outcome.retryable && outcome.status != chatgptwebauth.AccountInfoResultCanceled {
		call.includeRetryAttempt(attempt)
		if call.retryAt.IsZero() {
			delay := runtime.retryDelay(call.retryAttempt, call.authID)
			if retryAfter := clampChatGPTWebAccountInfoRetryAfter(outcome.retryAfter); retryAfter > delay {
				delay = retryAfter
			}
			call.retryAt = runtime.currentTime().Add(delay)
		}
		outcome.retryAt = call.retryAt
	}
	runtime.mu.Unlock()
	return outcome, waitForCompletion
}

func (runtime *chatGPTWebAccountInfoRuntime) persistenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if parent, ok := ctx.Value(chatGPTWebAccountInfoPersistenceContextKey{}).(context.Context); ok && parent != nil {
		return context.WithCancel(parent)
	}
	persistContext, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stopRequestCancellation := context.AfterFunc(ctx, func() {
		if !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
			cancel()
		}
	})
	if ctx.Err() != nil && !errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		cancel()
	}
	if runtime == nil || runtime.ctx == nil {
		return persistContext, func() {
			stopRequestCancellation()
			cancel()
		}
	}
	stopLifecycleCancellation := context.AfterFunc(runtime.ctx, cancel)
	if runtime.ctx.Err() != nil {
		cancel()
	}
	return persistContext, func() {
		stopRequestCancellation()
		stopLifecycleCancellation()
		cancel()
	}
}
