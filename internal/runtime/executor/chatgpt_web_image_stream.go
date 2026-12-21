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
	"github.com/router-for-me/CLIProxyAPI/v6/internal/imagetasks"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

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
	resources      *helps.ImageResources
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
	registry := &chatGPTWebImageExactStreamRegistry{resources: helps.RequestImageResources(ctx)}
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
		if registry.resources == nil {
			registry.resources = helps.DefaultImageResources()
		}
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
		registry.resources.ObserveTaskID()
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
	taskHandle := imagetasks.FromContext(ctx)
	base := context.Context(chatGPTWebImageTaskPollContext{Context: ctx})
	base = cliproxyexecutor.WithRequestPhaseObserver(base, cliproxyexecutor.RequestPhaseObserverFromContext(ctx))
	if leases := helps.ChatGPTWebImageMemoryLeaseSetFromContext(ctx); leases != nil {
		base = helps.WithChatGPTWebImageMemoryLeaseSet(base, leases)
	} else {
		base = helps.WithImageResources(base, helps.RequestImageResources(ctx))
	}
	base = imagetasks.WithHandle(base, taskHandle)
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
	watch := chatGPTWebImageWatchState{progress: lastStreamProgress, delay: e.imageSettleWait, polls: &polls, conversationID: conversationID, turn: turn}
	for {
		if ctx.Err() != nil {
			return
		}
		now := time.Now()
		if !polls.taskFallbackAt.IsZero() && !now.Before(polls.taskFallbackAt) {
			if streamSettleAt := watch.streamProgressSettleAt(); !streamSettleAt.IsZero() && now.Before(streamSettleAt) {
				polls.taskFallbackAt = streamSettleAt
			} else if !polls.requestRefresh() {
				candidate := watch.buildCandidate()
				taskStable := polls.stableTask() && watch.streamProgressSettled(now)
				outputCount := chatGPTWebImageOutputCount(candidate)
				if taskStable && (outputCount > 0 || polls.lastTaskFailure != "") &&
					!chatGPTWebImageHasUniqueReferences(watch.snapshot, polls.taskSnapshot) {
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
			if len(seed.TaskIDs) == 0 && watch.snapshot != nil {
				seed.TaskIDs = append([]string(nil), watch.snapshot.TaskIDs...)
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
			candidate := watch.buildCandidate()
			conversationStable := watch.settled(now)
			taskStable := polls.stableTask() && watch.streamProgressSettled(now)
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

		if errUpdate := polls.applyResults(ctx, events, now, nil); errUpdate != nil {
			// The primary SSE may still finish despite an exhausted auxiliary
			// budget. A later synchronous fallback shares this same budget.
			var limit *helps.ChatGPTWebResponseLimitError
			if !errors.As(errUpdate, &limit) {
				e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{err: errUpdate})
			}
			return
		}
		if events.conversationReady {
			if events.conversation.err != nil {
				polls.conversationError(ctx, events.conversation, now)
			} else if errConversation := watch.observe(events.conversation.accumulator, now); errConversation != nil {
				e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{err: errConversation})
				return
			}
		}
		candidate := watch.buildCandidate()
		outputCount := chatGPTWebImageOutputCount(candidate)
		if watch.settled(now) && (outputCount > 0 ||
			(polls.taskPoll == nil && (!polls.tasksEnabled || (polls.taskSnapshot != nil && !polls.taskState.HasPending())))) {
			if outputCount == 0 && candidate.FailureStatus == "" && polls.lastTaskFailure != "" {
				candidate.FailureStatus = polls.lastTaskFailure
			}
			candidate.Terminal = true
			e.publishChatGPTWebImageTaskWatchResult(ctx, streamBody, result, chatGPTWebImageTaskWatchResult{accumulator: candidate})
			return
		}
		polls.scheduleFallback(now, e.imageSettleWait, !watch.terminal || watch.settled(now), watch.snapshot)
	}
}

// The live watcher must wait for both a stable conversation and a quiet
// primary stream. No auxiliary snapshot may advance primary progress.
type chatGPTWebImageWatchState struct {
	polls          *chatGPTWebImagePollCycle
	progress       *atomic.Int64
	delay          time.Duration
	conversationID string
	turn           helps.ChatGPTWebImageTurn
	snapshot       *helps.ChatGPTWebImageAccumulator
	terminal       bool
	signature      string
	stable         int
	settleAt       time.Time
}

func (watch *chatGPTWebImageWatchState) streamProgressSettleAt() time.Time {
	if watch.progress == nil {
		return time.Time{}
	}
	progressAt := watch.progress.Load()
	if progressAt <= 0 {
		return time.Time{}
	}
	return time.Unix(0, progressAt).Add(watch.delay)
}

func (watch *chatGPTWebImageWatchState) streamProgressSettled(now time.Time) bool {
	settleAt := watch.streamProgressSettleAt()
	return settleAt.IsZero() || !now.Before(settleAt)
}

func (watch *chatGPTWebImageWatchState) settled(now time.Time) bool {
	if !watch.terminal || watch.stable < 2 ||
		(!watch.settleAt.IsZero() && now.Before(watch.settleAt)) {
		return false
	}
	return watch.streamProgressSettled(now)
}

func (watch *chatGPTWebImageWatchState) buildCandidate() *helps.ChatGPTWebImageAccumulator {
	polls := watch.polls
	candidate := &helps.ChatGPTWebImageAccumulator{ConversationID: watch.conversationID, Turn: watch.turn}
	if polls.taskSnapshot != nil {
		if merged, errMerge := helps.MergeChatGPTWebImageAccumulators(candidate, polls.taskSnapshot); errMerge == nil {
			candidate = merged
		} else {
			polls.tasksEnabled = false
			polls.taskSnapshot = nil
			polls.taskState = helps.ChatGPTWebImageTaskState{}
		}
	}
	if watch.snapshot != nil {
		if merged, errMerge := helps.MergeChatGPTWebImageAccumulators(candidate, watch.snapshot); errMerge == nil {
			candidate = merged
		} else {
			polls.conversationEnabled = false
			watch.snapshot = nil
			watch.terminal = false
			watch.settleAt = time.Time{}
		}
	}
	return candidate
}

func (watch *chatGPTWebImageWatchState) observe(snapshot *helps.ChatGPTWebImageAccumulator, now time.Time) error {
	polls := watch.polls
	watch.snapshot = snapshot
	watch.terminal = snapshot.Terminal
	polls.nextConversationPollAt = now.Add(polls.interval)
	if snapshot.Terminal {
		if failure := strings.TrimSpace(snapshot.FailureStatus); failure != "" {
			return chatGPTWebImageFailureError(failure)
		}
		signature := chatGPTWebImageReferenceSignature(snapshot)
		if watch.stable > 0 && signature == watch.signature {
			watch.stable++
		} else {
			watch.stable = 1
			watch.signature = signature
			watch.settleAt = now.Add(watch.delay)
		}
		if watch.settleAt.After(polls.nextConversationPollAt) {
			polls.nextConversationPollAt = watch.settleAt
		}
		if progress := watch.streamProgressSettleAt(); progress.After(polls.nextConversationPollAt) {
			polls.nextConversationPollAt = progress
		}
	} else {
		watch.stable = 0
		watch.signature = ""
		watch.settleAt = time.Time{}
	}
	polls.finishRefresh(now)
	return nil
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
