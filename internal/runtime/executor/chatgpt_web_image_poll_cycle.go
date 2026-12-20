package executor

import (
	"context"
	"errors"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
)

// One cycle is owned by either the live stream watcher or the synchronous
// fallback. Each source has its own schedule and at most one result in flight.
// Only the owner decides whether a snapshot can complete the original request.
type chatGPTWebImagePollCycle struct {
	maxPolls                               int
	interval                               time.Duration
	tasksEnabled, conversationEnabled      bool
	taskPolls, conversationPolls           int
	nextTaskPollAt, nextConversationPollAt time.Time
	taskPoll                               <-chan chatGPTWebImageTaskPollResult
	conversationPoll                       <-chan chatGPTWebImageConversationPollResult

	taskSnapshot                   *helps.ChatGPTWebImageAccumulator
	taskState                      helps.ChatGPTWebImageTaskState
	taskStateKnown                 bool
	lastTaskFailure, taskSignature string
	stableTaskSnapshots            int
	taskFallbackAt                 time.Time
	needsRefresh, refreshed        bool
}

func (e *ChatGPTWebExecutor) imagePollCycle() chatGPTWebImagePollCycle {
	limit := e.imageMaxPolls
	if limit <= 0 {
		limit = chatGPTWebImageMaxPollAttempts
	}
	return chatGPTWebImagePollCycle{maxPolls: limit, interval: e.imagePollInterval, tasksEnabled: true, conversationEnabled: true}
}

func (p *chatGPTWebImagePollCycle) close(cancel context.CancelFunc) {
	cancel()
	if p.taskPoll != nil {
		<-p.taskPoll
	}
	if p.conversationPoll != nil {
		<-p.conversationPoll
	}
}

func (p *chatGPTWebImagePollCycle) canStartTask() bool {
	return p.tasksEnabled && p.taskPoll == nil && p.taskPolls < p.maxPolls
}

func (p *chatGPTWebImagePollCycle) canStartConversation() bool {
	return p.conversationEnabled && p.conversationPoll == nil && p.conversationPolls < p.maxPolls
}

func (p *chatGPTWebImagePollCycle) exhausted() bool {
	tasksDone := !p.tasksEnabled || p.taskPoll == nil && p.taskPolls >= p.maxPolls
	conversationDone := !p.conversationEnabled || p.conversationPoll == nil && p.conversationPolls >= p.maxPolls
	return tasksDone && conversationDone
}

// Ask for one last conversation snapshot before accepting a stable task
// result. A response already in flight has its own settlement rules.
func (p *chatGPTWebImagePollCycle) requestRefresh() bool {
	if p.refreshed || !p.canStartConversation() {
		return false
	}
	p.taskFallbackAt = time.Time{}
	p.needsRefresh = true
	p.nextConversationPollAt = time.Time{}
	return true
}

func (p *chatGPTWebImagePollCycle) finishRefresh(now time.Time) {
	if p.needsRefresh {
		p.needsRefresh, p.refreshed = false, true
		p.taskFallbackAt = now
	}
}

type chatGPTWebImagePollEvents struct {
	task                                     chatGPTWebImageTaskPollResult
	conversation                             chatGPTWebImageConversationPollResult
	taskReady, conversationReady, timerFired bool
}

func (p *chatGPTWebImagePollCycle) wait(ctx context.Context, now time.Time) (chatGPTWebImagePollEvents, error) {
	var events chatGPTWebImagePollEvents
	var taskAt, conversationAt time.Time
	if p.canStartTask() {
		taskAt = p.nextTaskPollAt
	}
	if p.canStartConversation() {
		conversationAt = p.nextConversationPollAt
	}
	var timer *time.Timer
	var tick <-chan time.Time
	if at, ok := chatGPTWebNextImagePollAt(now, taskAt, conversationAt, p.taskFallbackAt); ok {
		timer = time.NewTimer(time.Until(at))
		tick = timer.C
	}
	select {
	case <-ctx.Done():
	case <-tick:
		events.timerFired = true
	case events.task, events.taskReady = <-p.taskPoll:
		p.taskPoll = nil
	case events.conversation, events.conversationReady = <-p.conversationPoll:
		p.conversationPoll = nil
	}
	if timer != nil {
		timer.Stop()
	}
	// A result and cancellation can both be ready at the same instant.
	if err := ctx.Err(); err != nil {
		return events, err
	}

	// When both sources completed, apply the task observation first even if
	// select picked the conversation. Never wait for the second source.
	if events.taskReady && p.conversationPoll != nil {
		select {
		case events.conversation, events.conversationReady = <-p.conversationPoll:
			p.conversationPoll = nil
		default:
		}
	}
	if events.conversationReady && p.taskPoll != nil {
		select {
		case events.task, events.taskReady = <-p.taskPoll:
			p.taskPoll = nil
		default:
		}
	}
	return events, nil
}

func (p *chatGPTWebImagePollCycle) resetEvidence(signature string) {
	p.taskSignature = signature
	p.stableTaskSnapshots = 0
	p.taskFallbackAt = time.Time{}
	p.needsRefresh, p.refreshed = false, false
}

// The synchronous path rebuilds its caller-owned accumulator before clearing
// a snapshot's failure marker. The stream watcher builds a candidate later.
func (p *chatGPTWebImagePollCycle) applyTask(ctx context.Context, result chatGPTWebImageTaskPollResult, now time.Time, rebuild func() error) error {
	if result.err != nil {
		retry := false
		var delay time.Duration
		if !result.protocolError && !chatGPTWebImageTaskQueryFatal(ctx, result.err) {
			delay, retry = chatGPTWebPollRetryDelay(result.err, p.interval)
		}
		if !retry {
			p.tasksEnabled = false
		}
		p.taskSnapshot = nil
		if rebuild != nil {
			if err := rebuild(); err != nil {
				return err
			}
		}
		p.taskState = helps.ChatGPTWebImageTaskState{}
		p.taskStateKnown = false
		p.resetEvidence("")
		if retry {
			p.nextTaskPollAt = now.Add(delay)
		}
		return nil
	}

	p.taskState, p.taskStateKnown = result.state, true
	p.taskSnapshot = result.accumulator
	p.nextTaskPollAt = now.Add(p.interval)
	if rebuild != nil {
		if err := rebuild(); err != nil {
			return err
		}
	}
	count := chatGPTWebImageOutputCount(p.taskSnapshot)
	terminal := p.taskState.AllTerminal()
	if terminal && count > 0 {
		p.lastTaskFailure = ""
	} else if terminal && p.taskSnapshot.FailureStatus != "" {
		p.lastTaskFailure = p.taskSnapshot.FailureStatus
	}
	p.taskSnapshot.FailureStatus = ""
	if !terminal || count == 0 && p.lastTaskFailure == "" {
		p.resetEvidence("")
		return nil
	}
	signature := "failure:" + p.lastTaskFailure
	if count > 0 {
		signature = "output:" + chatGPTWebImageReferenceSignature(p.taskSnapshot)
	}
	if signature == p.taskSignature {
		p.stableTaskSnapshots++
	} else {
		p.resetEvidence(signature)
	}
	return nil
}

func (p *chatGPTWebImagePollCycle) conversationError(ctx context.Context, result chatGPTWebImageConversationPollResult, now time.Time) {
	if result.protocolError {
		p.nextConversationPollAt = now.Add(p.interval)
		return
	}
	if !chatGPTWebImageTaskQueryFatal(ctx, result.err) {
		if delay, ok := chatGPTWebPollRetryDelay(result.err, p.interval); ok {
			p.nextConversationPollAt = now.Add(delay)
			return
		}
	}
	p.conversationEnabled = false
	p.finishRefresh(now)
}

// applyResults consumes task evidence before conversation evidence, even
// when both arrived together. The watcher alone may defer a budget error
// to an intact primary SSE. The synchronous owner must return it.
func (p *chatGPTWebImagePollCycle) applyResults(ctx context.Context, events chatGPTWebImagePollEvents, now time.Time, rebuild func() error) error {
	if events.taskReady {
		if err := imagePollSourceFailure(events.task.err); err != nil {
			return err
		}
		if err := p.applyTask(ctx, events.task, now, rebuild); err != nil {
			return err
		}
	}
	if events.conversationReady {
		return imagePollSourceFailure(events.conversation.err)
	}
	return nil
}

func imagePollSourceFailure(err error) error {
	if err == nil {
		return nil
	}
	var memory *chatGPTWebImageMemoryCapacityError
	var limit *helps.ChatGPTWebResponseLimitError
	if errors.As(err, &memory) || errors.As(err, &limit) || chatGPTWebImagePollAuthenticationError(err) {
		return err
	}
	return nil
}

func (p *chatGPTWebImagePollCycle) stableTask() bool {
	return p.taskStateKnown && p.taskState.AllTerminal() && p.stableTaskSnapshots >= 2
}

func (p *chatGPTWebImagePollCycle) scheduleFallback(now time.Time, settleWait time.Duration, conversationStable bool, conversation *helps.ChatGPTWebImageAccumulator) {
	if p.stableTaskSnapshots < 2 || !conversationStable || p.needsRefresh || !p.taskFallbackAt.IsZero() || chatGPTWebImageHasUniqueReferences(conversation, p.taskSnapshot) {
		return
	}
	p.refreshed = false
	p.taskFallbackAt = now.Add(settleWait)
}
