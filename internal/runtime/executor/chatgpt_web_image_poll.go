package executor

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	fhttp "github.com/bogdanfinn/fhttp"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

// ChatGPTWebImagePollRuntimeSnapshot contains only aggregate poll-slot data.
type ChatGPTWebImagePollRuntimeSnapshot struct {
	Limit            int    `json:"limit"`
	QueueLimit       int    `json:"queue_limit"`
	Active           int64  `json:"active"`
	Queued           int64  `json:"queued"`
	PeakActive       int64  `json:"peak_active"`
	PeakQueued       int64  `json:"peak_queued"`
	Shrinking        bool   `json:"shrinking"`
	AcquireAttempts  uint64 `json:"acquire_attempts"`
	Acquired         uint64 `json:"acquired"`
	ImmediateRejects uint64 `json:"immediate_rejects"`
	QueueRejects     uint64 `json:"queue_rejects"`
	TimedOut         uint64 `json:"timed_out"`
	Canceled         uint64 `json:"canceled"`
	TotalWaitNanos   uint64 `json:"total_wait_nanos"`
	MaxWaitNanos     uint64 `json:"max_wait_nanos"`
}

// ChatGPTWebImagePollSnapshot returns process-wide poll-slot metrics.
func ChatGPTWebImagePollSnapshot() ChatGPTWebImagePollRuntimeSnapshot {
	admission := cliproxyexecutor.ChatGPTWebImagePollAdmissionSnapshot()
	return ChatGPTWebImagePollRuntimeSnapshot{
		Limit:            admission.Limit,
		QueueLimit:       admission.QueueLimit,
		Active:           int64(admission.Active),
		Queued:           int64(admission.Queued),
		PeakActive:       int64(admission.PeakActive),
		PeakQueued:       int64(admission.PeakQueued),
		Shrinking:        admission.Shrinking,
		AcquireAttempts:  chatGPTWebImagePollMetrics.attempts.Load(),
		Acquired:         chatGPTWebImagePollMetrics.acquired.Load(),
		ImmediateRejects: admission.ImmediateRejects,
		QueueRejects:     admission.QueueRejects,
		TimedOut:         admission.TimedOut,
		Canceled:         admission.Canceled,
		TotalWaitNanos:   uint64(max(admission.TotalWait.Nanoseconds(), int64(0))),
		MaxWaitNanos:     uint64(max(admission.MaxWait.Nanoseconds(), int64(0))),
	}
}

type chatGPTWebPollResponseBudget struct {
	mu               sync.Mutex
	maxResponseBytes int
	remainingBytes   int
}

func newChatGPTWebPollResponseBudget(maxBytes int) *chatGPTWebPollResponseBudget {
	return &chatGPTWebPollResponseBudget{
		maxResponseBytes: maxBytes,
		remainingBytes:   maxBytes,
	}
}

func newChatGPTWebPollResponseLimit(maxBytes int) *chatGPTWebPollResponseBudget {
	return &chatGPTWebPollResponseBudget{
		maxResponseBytes: maxBytes,
		remainingBytes:   -1,
	}
}

func (budget *chatGPTWebPollResponseBudget) consume(size int) error {
	if budget == nil || size <= 0 {
		return nil
	}
	budget.mu.Lock()
	defer budget.mu.Unlock()
	if budget.maxResponseBytes < 1 || size > budget.maxResponseBytes {
		return &helps.ChatGPTWebResponseLimitError{
			Message: fmt.Sprintf("chatgpt web polling response exceeds %d bytes", budget.maxResponseBytes),
		}
	}
	if budget.remainingBytes >= 0 {
		if size > budget.remainingBytes {
			return &helps.ChatGPTWebResponseLimitError{
				Message: fmt.Sprintf("chatgpt web polling responses exceed %d total bytes", budget.maxResponseBytes),
			}
		}
		budget.remainingBytes -= size
	}
	return nil
}

func chatGPTWebSharedPollResponseBudget(budgets []*chatGPTWebPollResponseBudget) *chatGPTWebPollResponseBudget {
	for _, budget := range budgets {
		if budget != nil {
			return budget
		}
	}
	return newChatGPTWebPollResponseBudget(chatGPTWebPollResponseMaxBytes)
}

type chatGPTWebImageTaskPollResult struct {
	accumulator   *helps.ChatGPTWebImageAccumulator
	state         helps.ChatGPTWebImageTaskState
	err           error
	protocolError bool
}

type chatGPTWebImageConversationPollResult struct {
	accumulator   *helps.ChatGPTWebImageAccumulator
	err           error
	protocolError bool
}

func (e *ChatGPTWebExecutor) startChatGPTWebImageTaskPoll(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, conversationID string, budget *chatGPTWebPollResponseBudget) <-chan chatGPTWebImageTaskPollResult {
	return e.startChatGPTWebImageTaskPollForTurn(ctx, client, credential, conversationID, helps.ChatGPTWebImageTurn{}, budget)
}

func (e *ChatGPTWebExecutor) startChatGPTWebImageTaskPollForTurn(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, conversationID string, turn helps.ChatGPTWebImageTurn, budget *chatGPTWebPollResponseBudget) <-chan chatGPTWebImageTaskPollResult {
	seed := &helps.ChatGPTWebImageAccumulator{ConversationID: conversationID, Turn: turn}
	return e.startChatGPTWebImageTaskPollForAccumulator(ctx, client, credential, seed, budget, nil)
}

func (e *ChatGPTWebExecutor) startChatGPTWebImageTaskPollForAccumulator(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, seed *helps.ChatGPTWebImageAccumulator, budget *chatGPTWebPollResponseBudget, exactStreams *chatGPTWebImageExactStreamRegistry) <-chan chatGPTWebImageTaskPollResult {
	result := make(chan chatGPTWebImageTaskPollResult, 1)
	go func() {
		defer close(result)
		pollResult := e.fetchChatGPTWebImageTaskPages(ctx, client, credential, seed, budget, exactStreams)
		select {
		case result <- pollResult:
		case <-ctx.Done():
		}
	}()
	return result
}

func chatGPTWebImageTaskSeed(source *helps.ChatGPTWebImageAccumulator) *helps.ChatGPTWebImageAccumulator {
	if source == nil {
		return &helps.ChatGPTWebImageAccumulator{}
	}
	return &helps.ChatGPTWebImageAccumulator{
		ConversationID:     source.ConversationID,
		Turn:               source.Turn,
		TaskIDs:            append([]string(nil), source.TaskIDs...),
		ResponseMessageIDs: append([]string(nil), source.ResponseMessageIDs...),
	}
}

func (e *ChatGPTWebExecutor) fetchChatGPTWebImageTaskPages(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, seed *helps.ChatGPTWebImageAccumulator, budget *chatGPTWebPollResponseBudget, exactStreams *chatGPTWebImageExactStreamRegistry) chatGPTWebImageTaskPollResult {
	if seed == nil {
		seed = &helps.ChatGPTWebImageAccumulator{}
	}
	accumulator, errClone := helps.MergeChatGPTWebImageAccumulators(nil, seed)
	if errClone != nil {
		return chatGPTWebImageTaskPollResult{accumulator: accumulator, err: errClone, protocolError: true}
	}
	conversationID := strings.TrimSpace(accumulator.ConversationID)
	result := chatGPTWebImageTaskPollResult{accumulator: accumulator}
	knownTaskIDs := append([]string(nil), accumulator.TaskIDs...)
	exactStreams.observe(knownTaskIDs...)
	seenCursors := make(map[string]struct{}, chatGPTWebImageTaskMaxPages)
	cursor := ""
	for page := 0; page < chatGPTWebImageTaskMaxPages; page++ {
		path := "/backend-api/tasks"
		if cursor != "" {
			path += "?cursor=" + url.QueryEscape(cursor)
		}
		_, payload, releaseMemory, err := e.doChatGPTWebPollGET(ctx, client, credential, path, nil, budget)
		if releaseMemory != nil {
			releaseMemory()
		}
		if err != nil {
			result.err = err
			return result
		}
		chatGPTWebImageProtocolMetrics.taskPagesFetched.Add(1)
		pageAccumulator := &helps.ChatGPTWebImageAccumulator{
			ConversationID: conversationID,
			Turn:           accumulator.Turn,
			TaskIDs:        append([]string(nil), knownTaskIDs...),
		}
		pageState, errCapture := helps.CaptureChatGPTWebImageTasks(payload, conversationID, pageAccumulator)
		observeChatGPTWebImageTaskPage(pageState, errCapture)
		if errCapture != nil {
			result.err = errCapture
			result.protocolError = true
			return result
		}
		observeChatGPTWebImageProtocolAccumulator(pageAccumulator)
		for _, target := range pageState.Targets {
			exactStreams.observe(target.TaskID)
		}
		mergedAccumulator, errMerge := helps.MergeChatGPTWebImageAccumulators(accumulator, pageAccumulator)
		if errMerge != nil {
			result.err = errMerge
			result.protocolError = true
			return result
		}
		accumulator = mergedAccumulator
		result.accumulator = accumulator
		mergeChatGPTWebImageTaskState(&result.state, pageState)

		nextCursor, hasCursor, errCursor := helps.ChatGPTWebImageTasksNextCursor(payload)
		if errCursor != nil {
			result.err = errCursor
			result.protocolError = true
			return result
		}
		if chatGPTWebImageTaskIDsFound(knownTaskIDs, result.state.Targets) ||
			(pageState.Matched > 0 && pageState.AllTerminal()) || !hasCursor {
			break
		}
		if nextCursor == cursor {
			break
		}
		if _, duplicate := seenCursors[nextCursor]; duplicate {
			break
		}
		seenCursors[nextCursor] = struct{}{}
		cursor = nextCursor
	}

	for index := range result.state.Targets {
		target := &result.state.Targets[index]
		if strings.TrimSpace(target.ResponseMessageID) == "" || exactStreams == nil {
			continue
		}
		if target.Terminal && (chatGPTWebImageOutputCount(result.accumulator) > 0 || result.accumulator.FailureStatus != "") {
			continue
		}
		exactAccumulator := exactStreams.load(target.TaskID)
		var errExact error
		if exactAccumulator == nil {
			if !exactStreams.claim(target.TaskID) {
				continue
			}
			exactAccumulator, errExact = e.consumeChatGPTWebExactImageTaskStream(ctx, client, credential, conversationID, *target, budget)
		}
		if errExact != nil {
			if ctx != nil && ctx.Err() != nil {
				// A completed primary SSE cancels its watcher. The subsequent
				// poll phase must be able to resume an interrupted exact stream.
				exactStreams.mu.Lock()
				delete(exactStreams.attempted, target.TaskID)
				exactStreams.mu.Unlock()
				result.err = ctx.Err()
				return result
			}
			var limitErr *helps.ChatGPTWebResponseLimitError
			if errors.As(errExact, &limitErr) {
				result.err = errExact
				return result
			}
			if chatGPTWebImagePollAuthenticationError(errExact) {
				result.err = errExact
				return result
			}
			chatGPTWebImageProtocolMetrics.exactStreamFallbacks.Add(1)
			continue
		}
		exactStreams.store(target.TaskID, exactAccumulator)
		merged, errMerge := helps.MergeChatGPTWebImageAccumulators(result.accumulator, exactAccumulator)
		if errMerge != nil {
			result.err = errMerge
			result.protocolError = true
			return result
		}
		result.accumulator = merged
		if exactAccumulator.Terminal || exactAccumulator.FailureStatus != "" || exactAccumulator.StreamTerminal {
			if !target.Terminal {
				target.Terminal = true
				result.state.Terminal++
			}
		}
	}
	result.accumulator.Terminal = result.state.AllTerminal()
	return result
}

func mergeChatGPTWebImageTaskState(target *helps.ChatGPTWebImageTaskState, source helps.ChatGPTWebImageTaskState) {
	if target == nil {
		return
	}
	terminalTargets := 0
	for _, candidate := range source.Targets {
		if candidate.Terminal {
			terminalTargets++
		}
	}
	target.Matched += max(source.Matched-len(source.Targets), 0)
	target.Terminal += max(source.Terminal-terminalTargets, 0)
	for _, candidate := range source.Targets {
		found := false
		for index := range target.Targets {
			if target.Targets[index].TaskID != candidate.TaskID {
				continue
			}
			found = true
			if target.Targets[index].ResponseMessageID == "" {
				target.Targets[index].ResponseMessageID = candidate.ResponseMessageID
			}
			if candidate.Terminal && !target.Targets[index].Terminal {
				target.Targets[index].Terminal = true
				target.Terminal++
			}
			break
		}
		if !found {
			target.Targets = append(target.Targets, candidate)
			target.Matched++
			if candidate.Terminal {
				target.Terminal++
			}
		}
	}
}

func chatGPTWebImageTaskIDsFound(known []string, targets []helps.ChatGPTWebImageTaskTarget) bool {
	if len(known) == 0 {
		return false
	}
	for _, taskID := range known {
		found := false
		for _, target := range targets {
			if strings.TrimSpace(target.TaskID) == strings.TrimSpace(taskID) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func (e *ChatGPTWebExecutor) startChatGPTWebImageConversationPoll(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, conversationID string, budget *chatGPTWebPollResponseBudget) <-chan chatGPTWebImageConversationPollResult {
	return e.startChatGPTWebImageConversationPollForTurn(ctx, client, credential, conversationID, helps.ChatGPTWebImageTurn{}, budget)
}

func (e *ChatGPTWebExecutor) startChatGPTWebImageConversationPollForTurn(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, conversationID string, turn helps.ChatGPTWebImageTurn, budget *chatGPTWebPollResponseBudget) <-chan chatGPTWebImageConversationPollResult {
	result := make(chan chatGPTWebImageConversationPollResult, 1)
	go func() {
		defer close(result)
		pollResult := chatGPTWebImageConversationPollResult{
			accumulator: &helps.ChatGPTWebImageAccumulator{ConversationID: conversationID, Turn: turn},
		}
		path := "/backend-api/conversation/" + url.PathEscape(conversationID)
		_, payload, releaseMemory, err := e.doChatGPTWebPollGET(ctx, client, credential, path, nil, budget)
		if releaseMemory != nil {
			defer releaseMemory()
		}
		if err != nil {
			pollResult.err = err
		} else {
			pollResult.err = helps.CaptureChatGPTWebImageConversation(payload, pollResult.accumulator)
			pollResult.protocolError = pollResult.err != nil
			observeChatGPTWebImageProtocolAccumulator(pollResult.accumulator)
			if ctx != nil {
				if registry, _ := ctx.Value(chatGPTWebImageExactStreamContextKey{}).(*chatGPTWebImageExactStreamRegistry); registry != nil {
					registry.observe(pollResult.accumulator.TaskIDs...)
				}
			}
		}
		select {
		case result <- pollResult:
		case <-ctx.Done():
		}
	}()
	return result
}

func chatGPTWebNextImagePollAt(now time.Time, times ...time.Time) (time.Time, bool) {
	var next time.Time
	for _, candidate := range times {
		if candidate.IsZero() || !candidate.After(now) {
			continue
		}
		if next.IsZero() || candidate.Before(next) {
			next = candidate
		}
	}
	return next, !next.IsZero()
}

func (e *ChatGPTWebExecutor) pollChatGPTWebImageConversation(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, accumulator *helps.ChatGPTWebImageAccumulator, inputIDs map[string]struct{}, hasInitialOutput bool, budgets ...*chatGPTWebPollResponseBudget) error {
	ctx, exactStreams := withChatGPTWebImageExactStreamRegistry(ctx)
	if hasInitialOutput {
		if err := waitForChatGPTWebPoll(ctx, e.imageSettleWait); err != nil {
			return err
		}
	} else if err := waitForChatGPTWebPoll(ctx, e.imageInitialWait); err != nil {
		return err
	}
	pollBudget := chatGPTWebSharedPollResponseBudget(budgets)
	polls := e.imagePollCycle()
	pollContext, cancelPolls := context.WithCancel(newChatGPTWebImageTaskPollContext(ctx))
	defer polls.close(cancelPolls)
	lastStableSignature := chatGPTWebImageReferenceSignature(accumulator)
	stableSnapshots := 0
	var lastConversationErr error
	conversationTerminal := false
	emptyTerminalSnapshots := 0
	baseAccumulator, errClone := helps.MergeChatGPTWebImageAccumulators(nil, accumulator)
	if errClone != nil {
		return errClone
	}
	var conversationSnapshot *helps.ChatGPTWebImageAccumulator
	rebuildAccumulator := func() error {
		merged, errMerge := helps.MergeChatGPTWebImageAccumulators(baseAccumulator, polls.taskSnapshot)
		if errMerge != nil {
			return errMerge
		}
		merged, errMerge = helps.MergeChatGPTWebImageAccumulators(merged, conversationSnapshot)
		if errMerge != nil {
			return errMerge
		}
		*accumulator = *merged
		filterChatGPTWebInputImageIDs(accumulator, inputIDs)
		return nil
	}

	for {
		if errCtx := ctx.Err(); errCtx != nil {
			return errCtx
		}
		now := time.Now()
		if !polls.taskFallbackAt.IsZero() && !now.Before(polls.taskFallbackAt) {
			if !polls.requestRefresh() {
				taskStable := polls.taskStateKnown && polls.taskState.AllTerminal() && polls.stableTaskSnapshots >= 2
				outputCount := chatGPTWebImageOutputCount(accumulator)
				if taskStable && (outputCount > 0 || polls.lastTaskFailure != "") &&
					!chatGPTWebImageHasUniqueReferences(conversationSnapshot, polls.taskSnapshot) {
					if outputCount == 0 {
						return chatGPTWebImageFailureError(polls.lastTaskFailure)
					}
					accumulator.Terminal = true
					return nil
				}
				polls.taskFallbackAt = time.Time{}
				polls.refreshed = false
			}
		}
		if polls.canStartTask() && !now.Before(polls.nextTaskPollAt) {
			polls.taskPoll = e.startChatGPTWebImageTaskPollForAccumulator(pollContext, client, credential, chatGPTWebImageTaskSeed(accumulator), pollBudget, exactStreams)
			polls.taskPolls++
		}
		if polls.canStartConversation() && !now.Before(polls.nextConversationPollAt) {
			polls.conversationPoll = e.startChatGPTWebImageConversationPollForTurn(pollContext, client, credential, accumulator.ConversationID, accumulator.Turn, pollBudget)
			polls.conversationPolls++
		}

		if polls.exhausted() {
			outputCount := chatGPTWebImageOutputCount(accumulator)
			taskStable := polls.taskStateKnown && polls.taskState.AllTerminal() && polls.stableTaskSnapshots >= 2
			if outputCount > 0 && (conversationTerminal || taskStable) {
				accumulator.Terminal = true
				return nil
			}
			if taskStable && polls.lastTaskFailure != "" {
				return chatGPTWebImageFailureError(polls.lastTaskFailure)
			}
			if lastConversationErr != nil {
				return lastConversationErr
			}
			if polls.lastTaskFailure != "" {
				return chatGPTWebImageFailureError(polls.lastTaskFailure)
			}
			break
		}

		events, errWait := polls.wait(ctx, now)
		if errWait != nil {
			return errWait
		}
		now = time.Now()

		if events.taskReady {
			var memoryErr *chatGPTWebImageMemoryCapacityError
			if errors.As(events.task.err, &memoryErr) {
				return events.task.err
			}
			var limitErr *helps.ChatGPTWebResponseLimitError
			if errors.As(events.task.err, &limitErr) {
				return events.task.err
			}
			if chatGPTWebImagePollAuthenticationError(events.task.err) {
				return events.task.err
			}
			if errUpdate := polls.applyTask(ctx, events.task, now, rebuildAccumulator); errUpdate != nil {
				return errUpdate
			}
		}

		if events.conversationReady {
			var memoryErr *chatGPTWebImageMemoryCapacityError
			if errors.As(events.conversation.err, &memoryErr) {
				return events.conversation.err
			}
			if chatGPTWebImagePollAuthenticationError(events.conversation.err) {
				return events.conversation.err
			}
			if events.conversation.err == nil {
				lastConversationErr = nil
				conversationAccumulator := events.conversation.accumulator
				conversationTerminal = conversationAccumulator.Terminal
				conversationFailure := conversationAccumulator.FailureStatus
				conversationSnapshot = conversationAccumulator
				if errRebuild := rebuildAccumulator(); errRebuild != nil {
					return errRebuild
				}
				conversationOutputCount := chatGPTWebImageOutputCount(conversationAccumulator)
				outputCount := chatGPTWebImageOutputCount(accumulator)
				if conversationFailure != "" && conversationTerminal {
					return chatGPTWebImageFailureError(conversationFailure)
				}
				if outputCount > 0 {
					emptyTerminalSnapshots = 0
					if polls.taskStateKnown && polls.taskState.HasPending() && !conversationTerminal {
						lastStableSignature = ""
						stableSnapshots = 0
					} else {
						signature := chatGPTWebImageReferenceSignature(accumulator)
						if signature != "" && signature == lastStableSignature {
							stableSnapshots++
						} else {
							lastStableSignature = signature
							stableSnapshots = 0
						}
					}
					if conversationTerminal && stableSnapshots >= 1 {
						return nil
					}
					if len(accumulator.SedimentIDs) > 0 && (!polls.taskStateKnown || !polls.taskState.HasPending()) && stableSnapshots >= 1 {
						return nil
					}
					delay := e.imagePollInterval
					if conversationOutputCount > 0 && e.imageSettleWait > delay {
						delay = e.imageSettleWait
					}
					polls.nextConversationPollAt = now.Add(delay)
				} else {
					polls.nextConversationPollAt = now.Add(e.imagePollInterval)
					if conversationTerminal {
						emptyTerminalSnapshots++
					} else {
						emptyTerminalSnapshots = 0
					}
				}
				polls.finishRefresh(now)
			} else {
				lastConversationErr = events.conversation.err
				var limitErr *helps.ChatGPTWebResponseLimitError
				if errors.As(events.conversation.err, &limitErr) {
					return events.conversation.err
				}
				polls.conversationError(ctx, events.conversation, now)
			}
		}

		// An empty terminal conversation can precede the task's image reference.
		// Do not cancel an in-flight task lookup on the strength of one snapshot.
		if conversationTerminal && emptyTerminalSnapshots >= 2 && chatGPTWebImageOutputCount(accumulator) == 0 &&
			(polls.taskPoll == nil && (!polls.tasksEnabled || (polls.taskStateKnown && !polls.taskState.HasPending()))) {
			// Cancellation can also disable the task source while processing an
			// error. It must not count as evidence of a successful empty turn.
			if errCtx := ctx.Err(); errCtx != nil {
				return errCtx
			}
			if polls.lastTaskFailure != "" {
				return chatGPTWebImageFailureError(polls.lastTaskFailure)
			}
			helps.LogWithRequestID(ctx).WithFields(log.Fields{
				"provider": "chatgpt-web", "stage": "settle", "code": chatGPTWebImageErrorNoOutput,
				"conversation_polls": polls.conversationPolls, "task_polls": polls.taskPolls,
				"empty_terminal_snapshots": emptyTerminalSnapshots, "tasks_enabled": polls.tasksEnabled,
				"task_state_known": polls.taskStateKnown,
			}).Warn("chatgpt web image lookup confirmed terminal conversation without output")
			return newChatGPTWebImageNoOutputResultError()
		}

		conversationStable := !conversationTerminal || stableSnapshots >= 1
		if polls.stableTaskSnapshots >= 2 && conversationStable && !polls.needsRefresh &&
			!chatGPTWebImageHasUniqueReferences(conversationSnapshot, polls.taskSnapshot) && polls.taskFallbackAt.IsZero() {
			polls.refreshed = false
			polls.taskFallbackAt = now.Add(e.imageSettleWait)
		}
	}
	chatGPTWebImageProtocolMetrics.allSourcesExhaustedWithoutOutput.Add(1)
	return newChatGPTWebImageSettleStatusError(
		chatGPTWebImageErrorPollUnsettled,
		fmt.Sprintf("chatgpt web image generation remained incomplete after %d polls", polls.maxPolls),
	)
}

func chatGPTWebImageTaskQueryFatal(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return true
	}
	var memoryErr *chatGPTWebImageMemoryCapacityError
	if errors.As(err, &memoryErr) {
		return true
	}
	var limitErr *helps.ChatGPTWebResponseLimitError
	if errors.As(err, &limitErr) {
		return true
	}
	statusCode := statusCodeFromError(err)
	return statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden
}

func chatGPTWebPollRetryDelay(err error, fallback time.Duration) (time.Duration, bool) {
	var memoryErr *chatGPTWebImageMemoryCapacityError
	if errors.As(err, &memoryErr) {
		return 0, false
	}
	var limitErr *helps.ChatGPTWebResponseLimitError
	if errors.As(err, &limitErr) {
		return 0, false
	}
	statusCode := statusCodeFromError(err)
	retryable := statusCode == 0 || statusCode == http.StatusNotFound || statusCode == http.StatusConflict ||
		statusCode == http.StatusLocked || statusCode == http.StatusTooManyRequests ||
		(statusCode >= http.StatusInternalServerError && statusCode <= 599)
	if !retryable {
		return 0, false
	}
	var retryAfter interface{ RetryAfter() *time.Duration }
	if errors.As(err, &retryAfter) {
		if delay := retryAfter.RetryAfter(); delay != nil && *delay >= 0 {
			return *delay, true
		}
	}
	if fallback < 0 {
		fallback = 0
	}
	return fallback, true
}

func waitForChatGPTWebPoll(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		if ctx != nil {
			return ctx.Err()
		}
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	if ctx == nil {
		<-timer.C
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (e *ChatGPTWebExecutor) doChatGPTWebPollGET(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, path string, extra map[string]string, budget *chatGPTWebPollResponseBudget) (*fhttp.Response, []byte, func(), error) {
	setChatGPTWebImageTaskStage(ctx, "poll_slot_wait")
	releasePoll, errPoll := acquireChatGPTWebImagePollSlot(ctx)
	if errPoll != nil {
		return nil, nil, nil, errPoll
	}
	defer releasePoll()
	finishTaskPoll := beginChatGPTWebImageTaskPoll(ctx)
	started := time.Now()
	response, payload, release, err := e.doChatGPTWebGETWithBudget(ctx, client, credential, path, extra, budget, false, true)
	canceled := errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
	if ctx != nil && ctx.Err() != nil {
		canceled = true
	}
	finishTaskPoll(canceled)
	cliproxyexecutor.ObserveChatGPTWebImagePollCompletion(canceled)
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhasePollRequest, started)
	return response, payload, release, err
}

func acquireChatGPTWebImagePollSlot(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	started := time.Now()
	chatGPTWebImagePollMetrics.attempts.Add(1)
	release, err := cliproxyexecutor.AcquireChatGPTWebImagePoll(ctx)
	cliproxyexecutor.ObserveRequestPhaseContext(ctx, cliproxyexecutor.ImagePhasePollSlotWait, started)
	if err != nil {
		return nil, err
	}
	chatGPTWebImagePollMetrics.acquired.Add(1)
	return release, nil
}

func readChatGPTWebPollResponseBody(ctx context.Context, response *fhttp.Response, maxBytes int) ([]byte, func(), error) {
	if response == nil {
		return nil, nil, errors.New("chatgpt web response is nil")
	}
	estimatedBytes := response.ContentLength
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		estimatedBytes = chatGPTWebMaxErrorBodyBytes
	} else if estimatedBytes <= 0 || estimatedBytes > int64(maxBytes) {
		estimatedBytes = int64(maxBytes)
	}
	estimatedBytes = saturatingChatGPTWebImageMultiply(estimatedBytes, 2)
	var release func()
	var errAcquire error
	if leases := helps.ChatGPTWebImageMemoryLeaseSetFromContext(ctx); leases != nil {
		release, errAcquire = leases.AcquireTransient(ctx, max(estimatedBytes, int64(1)))
	} else {
		var acquired bool
		release, acquired = helps.TryAcquireChatGPTWebImageMemory(max(estimatedBytes, int64(1)))
		if !acquired {
			errAcquire = helps.ErrChatGPTWebImageMemoryQueueFull
		}
	}
	if errAcquire != nil {
		if response.Body != nil {
			_ = response.Body.Close()
		}
		if errors.Is(errAcquire, context.Canceled) || errors.Is(errAcquire, context.DeadlineExceeded) {
			return nil, nil, errAcquire
		}
		return nil, nil, &chatGPTWebImageMemoryCapacityError{stage: "settle"}
	}
	data, err := readChatGPTWebResponseBody(response, maxBytes)
	if err != nil {
		release()
		return nil, nil, err
	}
	return data, release, nil
}
