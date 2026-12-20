package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

// ChatGPTWebImageProtocolRuntimeSnapshot contains only aggregate image
// convergence counters. It never contains task, conversation, or asset IDs.
type ChatGPTWebImageProtocolRuntimeSnapshot struct {
	TaskIDsObserved                  uint64                                 `json:"task_ids_observed"`
	ExactStreamsStarted              uint64                                 `json:"exact_streams_started"`
	ExactStreamsCompleted            uint64                                 `json:"exact_streams_completed"`
	ExactStreamFallbacks             uint64                                 `json:"exact_stream_fallbacks"`
	FinalMessagesCaptured            uint64                                 `json:"final_messages_captured"`
	TaskPagesFetched                 uint64                                 `json:"task_pages_fetched"`
	HiddenOutputsIgnored             uint64                                 `json:"hidden_outputs_ignored"`
	IncompletePointersObserved       uint64                                 `json:"incomplete_pointers_observed"`
	AllSourcesExhaustedWithoutOutput uint64                                 `json:"all_sources_exhausted_without_output"`
	TaskDiagnostics                  ChatGPTWebImageTaskDiagnosticsSnapshot `json:"task_diagnostics"`
}

// ChatGPTWebImageTaskDiagnosticsSnapshot distinguishes empty responses from
// unrecognized shapes and records excluded by the current-turn identity checks.
type ChatGPTWebImageTaskDiagnosticsSnapshot struct {
	EmptyPages               uint64 `json:"empty_pages"`
	UnrecognizedPages        uint64 `json:"unrecognized_pages"`
	ParseErrors              uint64 `json:"parse_errors"`
	Records                  uint64 `json:"records"`
	InvalidRecords           uint64 `json:"invalid_records"`
	ImageRecords             uint64 `json:"image_records"`
	MatchedRecords           uint64 `json:"matched_records"`
	OtherConversationRecords uint64 `json:"other_conversation_records"`
	IdentityMismatchRecords  uint64 `json:"identity_mismatch_records"`
	MissingTaskIDRecords     uint64 `json:"missing_task_id_records"`
	MissingResponseIDRecords uint64 `json:"missing_response_id_records"`
}

// ChatGPTWebImageProtocolSnapshot returns process-wide image convergence
// counters without exposing upstream identities or response contents.
func ChatGPTWebImageProtocolSnapshot() ChatGPTWebImageProtocolRuntimeSnapshot {
	return ChatGPTWebImageProtocolRuntimeSnapshot{
		TaskIDsObserved:                  chatGPTWebImageProtocolMetrics.taskIDsObserved.Load(),
		ExactStreamsStarted:              chatGPTWebImageProtocolMetrics.exactStreamsStarted.Load(),
		ExactStreamsCompleted:            chatGPTWebImageProtocolMetrics.exactStreamsCompleted.Load(),
		ExactStreamFallbacks:             chatGPTWebImageProtocolMetrics.exactStreamFallbacks.Load(),
		FinalMessagesCaptured:            chatGPTWebImageProtocolMetrics.finalMessagesCaptured.Load(),
		TaskPagesFetched:                 chatGPTWebImageProtocolMetrics.taskPagesFetched.Load(),
		HiddenOutputsIgnored:             chatGPTWebImageProtocolMetrics.hiddenOutputsIgnored.Load(),
		IncompletePointersObserved:       chatGPTWebImageProtocolMetrics.incompletePointersObserved.Load(),
		AllSourcesExhaustedWithoutOutput: chatGPTWebImageProtocolMetrics.allSourcesExhaustedWithoutOutput.Load(),
		TaskDiagnostics: ChatGPTWebImageTaskDiagnosticsSnapshot{
			EmptyPages:               chatGPTWebImageProtocolMetrics.taskPagesEmpty.Load(),
			UnrecognizedPages:        chatGPTWebImageProtocolMetrics.taskPagesUnrecognized.Load(),
			ParseErrors:              chatGPTWebImageProtocolMetrics.taskPageParseErrors.Load(),
			Records:                  chatGPTWebImageProtocolMetrics.taskRecords.Load(),
			InvalidRecords:           chatGPTWebImageProtocolMetrics.taskInvalidRecords.Load(),
			ImageRecords:             chatGPTWebImageProtocolMetrics.taskImageRecords.Load(),
			MatchedRecords:           chatGPTWebImageProtocolMetrics.taskMatchedRecords.Load(),
			OtherConversationRecords: chatGPTWebImageProtocolMetrics.taskOtherConversationRecords.Load(),
			IdentityMismatchRecords:  chatGPTWebImageProtocolMetrics.taskIdentityMismatchRecords.Load(),
			MissingTaskIDRecords:     chatGPTWebImageProtocolMetrics.taskMissingIDRecords.Load(),
			MissingResponseIDRecords: chatGPTWebImageProtocolMetrics.taskMissingResponseIDRecords.Load(),
		},
	}
}

func observeChatGPTWebImageTaskPage(state helps.ChatGPTWebImageTaskState, err error) {
	if err != nil {
		chatGPTWebImageProtocolMetrics.taskPageParseErrors.Add(1)
		return
	}
	diagnostics := state.Diagnostics
	if !diagnostics.Recognized {
		chatGPTWebImageProtocolMetrics.taskPagesUnrecognized.Add(1)
		return
	}
	if diagnostics.Records == 0 {
		chatGPTWebImageProtocolMetrics.taskPagesEmpty.Add(1)
	}
	chatGPTWebImageProtocolMetrics.taskRecords.Add(uint64(diagnostics.Records))
	chatGPTWebImageProtocolMetrics.taskInvalidRecords.Add(uint64(diagnostics.InvalidRecords))
	chatGPTWebImageProtocolMetrics.taskImageRecords.Add(uint64(diagnostics.ImageRecords))
	chatGPTWebImageProtocolMetrics.taskMatchedRecords.Add(uint64(diagnostics.MatchedRecords))
	chatGPTWebImageProtocolMetrics.taskOtherConversationRecords.Add(uint64(diagnostics.OtherConversationRecords))
	chatGPTWebImageProtocolMetrics.taskIdentityMismatchRecords.Add(uint64(diagnostics.IdentityMismatchRecords))
	chatGPTWebImageProtocolMetrics.taskMissingIDRecords.Add(uint64(diagnostics.MissingTaskIDRecords))
	chatGPTWebImageProtocolMetrics.taskMissingResponseIDRecords.Add(uint64(diagnostics.MissingResponseIDRecords))
}

func observeChatGPTWebImageProtocolAccumulator(accumulator *helps.ChatGPTWebImageAccumulator) {
	if accumulator == nil {
		return
	}
	if accumulator.FinalMessageSeen {
		chatGPTWebImageProtocolMetrics.finalMessagesCaptured.Add(1)
	}
	if accumulator.HiddenOutputSeen {
		chatGPTWebImageProtocolMetrics.hiddenOutputsIgnored.Add(1)
	}
	if accumulator.IncompleteOutputSeen {
		chatGPTWebImageProtocolMetrics.incompletePointersObserved.Add(1)
	}
}

func consumeChatGPTWebImageStream(ctx context.Context, body io.Reader, accumulator *helps.ChatGPTWebImageAccumulator) error {
	return consumeChatGPTWebImageStreamWithLimitsAndProgress(
		ctx,
		body,
		accumulator,
		chatGPTWebImageStreamMaxBytes,
		chatGPTWebImageStreamMaxEvents,
		nil,
	)
}

func consumeChatGPTWebImageStreamWithLimits(ctx context.Context, body io.Reader, accumulator *helps.ChatGPTWebImageAccumulator, maxBytes, maxEvents int) error {
	return consumeChatGPTWebImageStreamWithLimitsAndProgress(ctx, body, accumulator, maxBytes, maxEvents, nil)
}

func consumeChatGPTWebImageStreamWithLimitsAndProgress(ctx context.Context, body io.Reader, accumulator *helps.ChatGPTWebImageAccumulator, maxBytes, maxEvents int, onProgress func()) error {
	decoder := helps.NewChatGPTWebSSEDecoder(chatGPTWebSSEMaxFrameBytes)
	buffer := make([]byte, 32<<10)
	totalBytes := 0
	eventCount := 0
	applyPayloads := func(payloads [][]byte) (bool, error) {
		for _, payload := range payloads {
			eventCount++
			if maxEvents > 0 && eventCount > maxEvents {
				return false, &helps.ChatGPTWebResponseLimitError{
					Message: "chatgpt web image stream exceeds the event limit",
				}
			}
			done, err := accumulator.Apply(payload)
			if err != nil {
				return false, err
			}
			if onProgress != nil {
				onProgress()
			}
			if done {
				return true, nil
			}
		}
		return false, nil
	}
	for {
		count, errRead := body.Read(buffer)
		if count > 0 {
			if maxBytes > 0 && count > maxBytes-totalBytes {
				return &helps.ChatGPTWebResponseLimitError{
					Message: "chatgpt web image stream exceeds the response limit",
				}
			}
			totalBytes += count
			payloads, err := decoder.Feed(buffer[:count], false)
			if err != nil {
				return err
			}
			done, errConsume := applyPayloads(payloads)
			if errConsume != nil {
				return errConsume
			}
			if done {
				return nil
			}
		}
		if errRead != nil {
			if !errors.Is(errRead, io.EOF) {
				return errRead
			}
			payloads, err := decoder.Feed(nil, true)
			if err != nil {
				return err
			}
			done, errConsume := applyPayloads(payloads)
			if errConsume != nil {
				return errConsume
			}
			if done {
				return nil
			}
			if accumulator.StreamTerminal || accumulator.FailureStatus != "" {
				return nil
			}
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("%w: %v", errChatGPTWebImageIncompleteStream, helps.IncompleteStreamError("chatgpt web image"))
		}
	}
}

type chatGPTWebImageTaskWatchResult struct {
	accumulator *helps.ChatGPTWebImageAccumulator
	err         error
}

type chatGPTWebImageExactStreamRegistry struct {
	mu             sync.Mutex
	observed       map[string]struct{}
	attempted      map[string]struct{}
	completed      map[string]*helps.ChatGPTWebImageAccumulator
	primaryTaskIDs []string
}

type chatGPTWebImageExactStreamContextKey struct{}

func withChatGPTWebImageExactStreamRegistry(ctx context.Context) (context.Context, *chatGPTWebImageExactStreamRegistry) {
	if ctx == nil {
		ctx = context.Background()
	}
	if registry, _ := ctx.Value(chatGPTWebImageExactStreamContextKey{}).(*chatGPTWebImageExactStreamRegistry); registry != nil {
		return ctx, registry
	}
	registry := &chatGPTWebImageExactStreamRegistry{}
	return context.WithValue(ctx, chatGPTWebImageExactStreamContextKey{}, registry), registry
}

func (registry *chatGPTWebImageExactStreamRegistry) observePrimary(taskIDs []string) {
	registry.mu.Lock()
	// The primary accumulator is append-only and already bounds these IDs.
	previous := len(registry.primaryTaskIDs)
	if len(taskIDs) <= previous {
		registry.mu.Unlock()
		return
	}
	registry.primaryTaskIDs = append([]string(nil), taskIDs...)
	registry.mu.Unlock()
	registry.observe(taskIDs[previous:]...)
}

func (registry *chatGPTWebImageExactStreamRegistry) seed(source *helps.ChatGPTWebImageAccumulator) *helps.ChatGPTWebImageAccumulator {
	seed := chatGPTWebImageTaskSeed(source)
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if len(registry.primaryTaskIDs) > 0 {
		seed.TaskIDs = append([]string(nil), registry.primaryTaskIDs...)
	}
	return seed
}

func (registry *chatGPTWebImageExactStreamRegistry) observe(taskIDs ...string) {
	if registry == nil {
		return
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.observed == nil {
		registry.observed = make(map[string]struct{})
	}
	for _, taskID := range taskIDs {
		taskID = strings.TrimSpace(taskID)
		if taskID == "" {
			continue
		}
		if _, exists := registry.observed[taskID]; exists {
			continue
		}
		registry.observed[taskID] = struct{}{}
		chatGPTWebImageProtocolMetrics.taskIDsObserved.Add(1)
	}
}

func (registry *chatGPTWebImageExactStreamRegistry) claim(taskID string) bool {
	if registry == nil {
		return false
	}
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return false
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.attempted == nil {
		registry.attempted = make(map[string]struct{})
	}
	if _, exists := registry.attempted[taskID]; exists {
		return false
	}
	registry.attempted[taskID] = struct{}{}
	return true
}

func (registry *chatGPTWebImageExactStreamRegistry) store(taskID string, accumulator *helps.ChatGPTWebImageAccumulator) {
	if registry == nil || accumulator == nil {
		return
	}
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.completed == nil {
		registry.completed = make(map[string]*helps.ChatGPTWebImageAccumulator)
	}
	registry.completed[taskID] = accumulator
}

func (registry *chatGPTWebImageExactStreamRegistry) load(taskID string) *helps.ChatGPTWebImageAccumulator {
	if registry == nil {
		return nil
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	return registry.completed[strings.TrimSpace(taskID)]
}

type chatGPTWebImageWatchBody struct {
	io.ReadCloser
	closedByWatcher atomic.Bool
}

type chatGPTWebImageBudgetReader struct {
	reader io.Reader
	budget *chatGPTWebPollResponseBudget
}

func (reader *chatGPTWebImageBudgetReader) Read(buffer []byte) (int, error) {
	if reader == nil || reader.reader == nil {
		return 0, io.EOF
	}
	count, errRead := reader.reader.Read(buffer)
	if count > 0 {
		if errBudget := reader.budget.consume(count); errBudget != nil {
			return 0, errBudget
		}
	}
	return count, errRead
}

func (body *chatGPTWebImageWatchBody) Read(buffer []byte) (int, error) {
	count, err := body.ReadCloser.Read(buffer)
	if err != nil && body.closedByWatcher.Load() {
		return count, fmt.Errorf("%w: %v", errChatGPTWebImageStreamClosedByWatcher, err)
	}
	return count, err
}

func (body *chatGPTWebImageWatchBody) closeByWatcher() error {
	body.closedByWatcher.Store(true)
	return body.ReadCloser.Close()
}

// chatGPTWebImageTaskPollContext keeps cancellation and deadlines without
// attaching concurrent image-poll responses to the primary upstream request log.
type chatGPTWebImageTaskPollContext struct {
	context.Context
}

func (chatGPTWebImageTaskPollContext) Value(any) any { return nil }

func newChatGPTWebImageTaskPollContext(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	taskHandle := chatGPTWebImageTaskHandleFromContext(ctx)
	base := context.Context(chatGPTWebImageTaskPollContext{Context: ctx})
	base = cliproxyexecutor.WithRequestPhaseObserver(base, cliproxyexecutor.RequestPhaseObserverFromContext(ctx))
	base = helps.WithChatGPTWebImageMemoryLeaseSet(base, helps.ChatGPTWebImageMemoryLeaseSetFromContext(ctx))
	base = withChatGPTWebImageTaskHandle(base, taskHandle)
	if registry, _ := ctx.Value(chatGPTWebImageExactStreamContextKey{}).(*chatGPTWebImageExactStreamRegistry); registry != nil {
		base = context.WithValue(base, chatGPTWebImageExactStreamContextKey{}, registry)
	}
	return base
}

func (e *ChatGPTWebExecutor) watchChatGPTWebImageTasks(ctx context.Context, client *chatgptwebauth.Client, credential *chatgptwebauth.Credential, conversationID string, turn helps.ChatGPTWebImageTurn, streamBody *chatGPTWebImageWatchBody, result chan<- chatGPTWebImageTaskWatchResult, progress <-chan struct{}, lastStreamProgress *atomic.Int64, pollBudget *chatGPTWebPollResponseBudget) {
	ctx, exactStreams := withChatGPTWebImageExactStreamRegistry(ctx)
	if err := waitForChatGPTWebImageIdle(ctx, e.imageInitialWait, progress); err != nil {
		return
	}
	pollBudget = chatGPTWebSharedPollResponseBudget([]*chatGPTWebPollResponseBudget{pollBudget})
	polls := e.imagePollCycle()
	pollContext, cancelPolls := context.WithCancel(newChatGPTWebImageTaskPollContext(ctx))
	defer polls.close(cancelPolls)
	var conversationSnapshot *helps.ChatGPTWebImageAccumulator
	conversationTerminal := false
	lastConversationTerminalSignature := ""
	stableConversationTerminalSnapshots := 0
	conversationSettleAt := time.Time{}
	streamProgressSettleAt := func() time.Time {
		if lastStreamProgress == nil {
			return time.Time{}
		}
		progressAt := lastStreamProgress.Load()
		if progressAt <= 0 {
			return time.Time{}
		}
		return time.Unix(0, progressAt).Add(e.imageSettleWait)
	}
	streamProgressSettled := func(now time.Time) bool {
		settleAt := streamProgressSettleAt()
		return settleAt.IsZero() || !now.Before(settleAt)
	}
	conversationSettled := func(now time.Time) bool {
		if !conversationTerminal || stableConversationTerminalSnapshots < 2 ||
			(!conversationSettleAt.IsZero() && now.Before(conversationSettleAt)) {
			return false
		}
		return streamProgressSettled(now)
	}

	buildCandidate := func() *helps.ChatGPTWebImageAccumulator {
		candidate := &helps.ChatGPTWebImageAccumulator{ConversationID: conversationID, Turn: turn}
		if polls.taskSnapshot != nil {
			if merged, errMerge := helps.MergeChatGPTWebImageAccumulators(candidate, polls.taskSnapshot); errMerge == nil {
				candidate = merged
			} else {
				polls.tasksEnabled = false
				polls.taskSnapshot = nil
				polls.taskState = helps.ChatGPTWebImageTaskState{}
			}
		}
		if conversationSnapshot != nil {
			if merged, errMerge := helps.MergeChatGPTWebImageAccumulators(candidate, conversationSnapshot); errMerge == nil {
				candidate = merged
			} else {
				polls.conversationEnabled = false
				conversationSnapshot = nil
				conversationTerminal = false
				conversationSettleAt = time.Time{}
			}
		}
		return candidate
	}

	for {
		if ctx.Err() != nil {
			return
		}
		now := time.Now()
		if !polls.taskFallbackAt.IsZero() && !now.Before(polls.taskFallbackAt) {
			if streamSettleAt := streamProgressSettleAt(); !streamSettleAt.IsZero() && now.Before(streamSettleAt) {
				polls.taskFallbackAt = streamSettleAt
			} else if !polls.requestRefresh() {
				candidate := buildCandidate()
				taskStable := polls.taskState.AllTerminal() && polls.stableTaskSnapshots >= 2 && streamProgressSettled(now)
				outputCount := chatGPTWebImageOutputCount(candidate)
				if taskStable && (outputCount > 0 || polls.lastTaskFailure != "") &&
					!chatGPTWebImageHasUniqueReferences(conversationSnapshot, polls.taskSnapshot) {
					if outputCount == 0 {
						candidate.FailureStatus = polls.lastTaskFailure
					}
					candidate.Terminal = true
					e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{accumulator: candidate})
					return
				}
				polls.taskFallbackAt = time.Time{}
				polls.refreshed = false
			}
		}
		if polls.canStartTask() && !now.Before(polls.nextTaskPollAt) {
			seed := exactStreams.seed(polls.taskSnapshot)
			if len(seed.TaskIDs) == 0 && conversationSnapshot != nil {
				seed.TaskIDs = append([]string(nil), conversationSnapshot.TaskIDs...)
			}
			seed.ConversationID = conversationID
			seed.Turn = turn
			polls.taskPoll = e.startChatGPTWebImageTaskPollForAccumulator(pollContext, client, credential, seed, pollBudget, exactStreams)
			polls.taskPolls++
		}
		if polls.canStartConversation() && !now.Before(polls.nextConversationPollAt) {
			polls.conversationPoll = e.startChatGPTWebImageConversationPollForTurn(pollContext, client, credential, conversationID, turn, pollBudget)
			polls.conversationPolls++
		}

		if polls.exhausted() {
			candidate := buildCandidate()
			conversationStable := conversationSettled(now)
			taskStable := polls.taskState.AllTerminal() && polls.stableTaskSnapshots >= 2 && streamProgressSettled(now)
			if (conversationStable || taskStable) && (chatGPTWebImageOutputCount(candidate) > 0 || polls.lastTaskFailure != "") {
				if chatGPTWebImageOutputCount(candidate) == 0 {
					candidate.FailureStatus = polls.lastTaskFailure
				}
				candidate.Terminal = true
				e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{accumulator: candidate})
			}
			return
		}

		events, errWait := polls.wait(ctx, now)
		if errWait != nil {
			return
		}
		if events.timerFired {
			continue
		}
		now = time.Now()

		if events.taskReady {
			var memoryErr *chatGPTWebImageMemoryCapacityError
			if errors.As(events.task.err, &memoryErr) {
				e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{err: events.task.err})
				return
			}
			var limitErr *helps.ChatGPTWebResponseLimitError
			if errors.As(events.task.err, &limitErr) {
				// The primary SSE remains authoritative while it is healthy. If it
				// later ends incomplete, the synchronous fallback will surface the
				// exhausted shared polling budget.
				return
			}
			if chatGPTWebImagePollAuthenticationError(events.task.err) {
				e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{err: events.task.err})
				return
			}
			if errUpdate := polls.applyTask(ctx, events.task, now, nil); errUpdate != nil {
				e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{err: errUpdate})
				return
			}
		}

		if events.conversationReady {
			var memoryErr *chatGPTWebImageMemoryCapacityError
			if errors.As(events.conversation.err, &memoryErr) {
				e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{err: events.conversation.err})
				return
			}
			var limitErr *helps.ChatGPTWebResponseLimitError
			if errors.As(events.conversation.err, &limitErr) {
				// Do not replace a still-running primary SSE with an auxiliary
				// polling limit error.
				return
			}
			if chatGPTWebImagePollAuthenticationError(events.conversation.err) {
				e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{err: events.conversation.err})
				return
			}
			if events.conversation.err == nil {
				conversationSnapshot = events.conversation.accumulator
				conversationTerminal = conversationSnapshot.Terminal
				polls.nextConversationPollAt = now.Add(e.imagePollInterval)
				if conversationTerminal {
					if failure := strings.TrimSpace(conversationSnapshot.FailureStatus); failure != "" {
						e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{
							err: chatGPTWebImageFailureError(failure),
						})
						return
					}
					signature := chatGPTWebImageReferenceSignature(conversationSnapshot)
					if signature == lastConversationTerminalSignature {
						stableConversationTerminalSnapshots++
					} else {
						lastConversationTerminalSignature = signature
						stableConversationTerminalSnapshots = 1
						conversationSettleAt = now.Add(e.imageSettleWait)
					}
					if conversationSettleAt.After(polls.nextConversationPollAt) {
						polls.nextConversationPollAt = conversationSettleAt
					}
					if lastStreamProgress != nil {
						progressAt := lastStreamProgress.Load()
						if progressAt > 0 {
							streamSettleAt := time.Unix(0, progressAt).Add(e.imageSettleWait)
							if streamSettleAt.After(polls.nextConversationPollAt) {
								polls.nextConversationPollAt = streamSettleAt
							}
						}
					}
				} else {
					lastConversationTerminalSignature = ""
					stableConversationTerminalSnapshots = 0
					conversationSettleAt = time.Time{}
				}
				polls.finishRefresh(now)
			} else {
				polls.conversationError(ctx, events.conversation, now)
			}
		}

		candidate := buildCandidate()
		outputCount := chatGPTWebImageOutputCount(candidate)
		if conversationSettled(now) && (outputCount > 0 ||
			(polls.taskPoll == nil && (!polls.tasksEnabled || (polls.taskSnapshot != nil && !polls.taskState.HasPending())))) {
			if outputCount == 0 && candidate.FailureStatus == "" && polls.lastTaskFailure != "" {
				candidate.FailureStatus = polls.lastTaskFailure
			}
			candidate.Terminal = true
			e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{accumulator: candidate})
			return
		}
		if polls.stableTaskSnapshots >= 2 && !polls.needsRefresh && polls.taskFallbackAt.IsZero() {
			conversationStable := !conversationTerminal || conversationSettled(now)
			if conversationStable && !chatGPTWebImageHasUniqueReferences(conversationSnapshot, polls.taskSnapshot) {
				polls.refreshed = false
				polls.taskFallbackAt = now.Add(e.imageSettleWait)
			}
		}
	}
}

func waitForChatGPTWebImageIdle(ctx context.Context, delay time.Duration, _ <-chan struct{}) error {
	return waitForChatGPTWebPoll(ctx, delay)
}

func (e *ChatGPTWebExecutor) publishChatGPTWebImageTaskWatchResult(ctx context.Context, streamBody *chatGPTWebImageWatchBody, result chan<- chatGPTWebImageTaskWatchResult, value chatGPTWebImageTaskWatchResult) {
	select {
	case <-ctx.Done():
		return
	default:
	}
	streamBody.closedByWatcher.Store(true)
	result <- value
	if err := streamBody.closeByWatcher(); err != nil {
		log.Debugf("chatgpt web executor: close completed image stream: %v", err)
	}
}
