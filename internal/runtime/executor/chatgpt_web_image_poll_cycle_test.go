package executor

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
)

func TestChatGPTWebImagePollCycleConsumesBothSourcesBeforeSettlement(t *testing.T) {
	e := &ChatGPTWebExecutor{imageMaxPolls: 1}
	p := e.imagePollCycle()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	task := make(chan chatGPTWebImageTaskPollResult, 1)
	conversation := make(chan chatGPTWebImageConversationPollResult, 1)
	p.taskPoll, p.conversationPoll = task, conversation
	p.taskPolls, p.conversationPolls = 1, 1
	if p.exhausted() || p.canStartTask() || p.requestRefresh() {
		t.Fatal("in-flight work was forgotten")
	}
	task <- chatGPTWebImageTaskPollResult{state: helps.ChatGPTWebImageTaskState{Matched: 1}}
	conversation <- chatGPTWebImageConversationPollResult{accumulator: &helps.ChatGPTWebImageAccumulator{Terminal: true}}
	events, err := p.wait(ctx, time.Now())
	if err != nil || !events.taskReady || !events.conversationReady || events.timerFired || events.task.state.Matched != 1 || !events.conversation.accumulator.Terminal {
		t.Fatalf("paired result not consumed together: %v", err)
	}
	if !p.exhausted() || p.taskPoll != nil || p.conversationPoll != nil {
		t.Fatal("completed sources still active")
	}
	p.close(cancel)
	if ctx.Err() != context.Canceled {
		t.Fatal("cycle cleanup did not release context")
	}
}

func TestChatGPTWebImagePollCycleRefreshAndRetry(t *testing.T) {
	p := (&ChatGPTWebExecutor{imagePollInterval: time.Second}).imagePollCycle()
	now := time.Unix(360, 0)
	var rebuilds int
	rebuild := func() error {
		rebuilds++
		if p.taskSnapshot == nil || p.taskSnapshot.FailureStatus != "failed" {
			t.Fatal("snapshot cleared before accumulator rebuild")
		}
		return nil
	}
	for range 3 {
		observation := chatGPTWebImageTaskPollResult{accumulator: &helps.ChatGPTWebImageAccumulator{FailureStatus: "failed"}, state: helps.ChatGPTWebImageTaskState{Matched: 1, Terminal: 1}}
		if err := p.applyTask(t.Context(), observation, now, rebuild); err != nil {
			t.Fatal(err)
		}
		if p.taskSnapshot.FailureStatus != "" {
			t.Fatal("task failure leaked into the merged snapshot")
		}
	}
	if rebuilds != 3 || p.stableTaskSnapshots != 2 || p.lastTaskFailure != "failed" {
		t.Fatal("unstable task evidence")
	}
	p.taskFallbackAt = now
	p.nextConversationPollAt = now.Add(time.Minute)
	if !p.requestRefresh() || !p.nextConversationPollAt.IsZero() || !p.taskFallbackAt.IsZero() {
		t.Fatal("did not schedule final refresh")
	}
	p.finishRefresh(now)
	if p.requestRefresh() || p.needsRefresh || p.taskFallbackAt != now {
		t.Fatal("repeated final refresh")
	}
	temporary := errors.New("temporary")
	if err := p.applyTask(t.Context(), chatGPTWebImageTaskPollResult{err: temporary}, now, nil); err != nil {
		t.Fatal(err)
	}
	if !p.tasksEnabled || p.taskSnapshot != nil || p.taskStateKnown || p.stableTaskSnapshots != 0 || p.refreshed || p.lastTaskFailure != "failed" || !p.nextTaskPollAt.Equal(now.Add(time.Second)) {
		t.Fatal("retry must reset observations but retain the final failure")
	}
	if err := p.applyTask(t.Context(), chatGPTWebImageTaskPollResult{err: temporary, protocolError: true}, now, nil); err != nil {
		t.Fatal(err)
	}
	if p.tasksEnabled || !p.canStartConversation() {
		t.Fatal("task protocol error disabled the wrong source")
	}
}

func TestChatGPTWebImagePollCycleCancellationAndTimer(t *testing.T) {
	p := (&ChatGPTWebExecutor{}).imagePollCycle()
	past := time.Now().Add(-time.Minute)
	p.taskFallbackAt = past.Add(time.Second)
	event, err := p.wait(t.Context(), past)
	if err != nil || !event.timerFired || event.taskReady || event.conversationReady {
		t.Fatalf("timer marked an endpoint ready: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	p.taskFallbackAt = time.Now().Add(time.Hour)
	if _, err := p.wait(ctx, time.Now()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled wait: %v", err)
	}
}

func TestImageWatcherWaitsForQuietProgressAndStableSnapshot(t *testing.T) {
	now := time.Unix(9000, 0)
	var progress atomic.Int64
	polls := (&ChatGPTWebExecutor{imagePollInterval: time.Second}).imagePollCycle()
	w := chatGPTWebImageWatchState{polls: &polls, progress: &progress, delay: 5 * time.Second}
	observe := func(timestamp time.Time, terminal bool) {
		t.Helper()
		if err := w.observe(&helps.ChatGPTWebImageAccumulator{Terminal: terminal}, timestamp); err != nil {
			t.Fatal(err)
		}
	}
	observe(now, true)
	if w.settled(now.Add(time.Hour)) {
		t.Fatal("one empty terminal snapshot cannot settle")
	}
	observe(now.Add(time.Second), true)
	if w.settled(now.Add(2 * time.Second)) {
		t.Fatal("second empty snapshot ignored settle delay")
	}
	progress.Store(now.Add(4 * time.Second).UnixNano())
	if w.settled(now.Add(5*time.Second)) || !w.settled(now.Add(9*time.Second)) {
		t.Fatal("live progress did not extend the wait")
	}
	observe(now.Add(10*time.Second), false)
	observe(now.Add(11*time.Second), true)
	if w.settled(now.Add(time.Hour)) {
		t.Fatal("terminal evidence survived an intervening unfinished conversation")
	}
}

func TestImagePollCycleAppliesBothResultsInOrder(t *testing.T) {
	polls := (&ChatGPTWebExecutor{}).imagePollCycle()
	limit := &helps.ChatGPTWebResponseLimitError{}
	events := chatGPTWebImagePollEvents{taskReady: true, conversationReady: true,
		task:         chatGPTWebImageTaskPollResult{accumulator: &helps.ChatGPTWebImageAccumulator{}},
		conversation: chatGPTWebImageConversationPollResult{err: limit},
	}
	rebuilt := 0
	err := polls.applyResults(t.Context(), events, time.Now(), func() error { rebuilt++; return nil })
	if err != limit || rebuilt != 1 || !polls.taskStateKnown {
		t.Fatalf("task result/limit order changed: %d, %v", rebuilt, err)
	}
}
