package imagetasks

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

type testClock struct {
	now time.Time
}

func (clock *testClock) Now() time.Time {
	return clock.now
}

func (clock *testClock) Advance(duration time.Duration) {
	clock.now = clock.now.Add(duration)
}

func TestChatGPTWebImageTaskRegistryTracksOnlySafeDiagnostics(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 8, 26, 2, 0, 0, 0, time.UTC)}
	registry := NewRegistry(clock.Now)
	const authID = "chatgpt-web-sensitive-account@example.com.json"
	ctx, handle := registry.Begin(t.Context(), authID)
	if FromContext(ctx) != handle {
		t.Fatal("task handle was not attached to the request context")
	}
	handle.setStage("starting_generation")
	clock.Advance(2 * time.Minute)
	finishPoll := BeginPoll(ctx)
	clock.Advance(3 * time.Second)
	finishPoll(false)

	snapshot := registry.Snapshot()
	if snapshot.Active != 1 || len(snapshot.Tasks) != 1 {
		t.Fatalf("task snapshot = %#v", snapshot)
	}
	task := snapshot.Tasks[0]
	if task.ID != handle.id || task.Stage != "poll_wait" || task.PollsInFlight != 0 || task.LastPollCompletedAt == nil {
		t.Fatalf("task = %#v", task)
	}
	if task.CredentialFingerprint == "" || strings.Contains(task.CredentialFingerprint, "sensitive") {
		t.Fatalf("credential fingerprint = %q", task.CredentialFingerprint)
	}
	payload, errMarshal := json.Marshal(snapshot)
	if errMarshal != nil {
		t.Fatalf("json.Marshal() error = %v", errMarshal)
	}
	if strings.Contains(string(payload), authID) {
		t.Fatalf("task snapshot exposed auth ID: %s", payload)
	}
	handle.Finish()
	if got := registry.Snapshot().Active; got != 0 {
		t.Fatalf("active after finish = %d, want 0", got)
	}
}

func TestChatGPTWebImageTaskRegistryCancelIsIdempotent(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 8, 26, 2, 0, 0, 0, time.UTC)}
	registry := NewRegistry(clock.Now)
	ctx, handle := registry.Begin(t.Context(), "auth-a")

	first, found := registry.Cancel(handle.id)
	if !found || first.Status != "canceling" {
		t.Fatalf("first cancel = %#v, found=%t", first, found)
	}
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("task context was not canceled")
	}
	if !errors.Is(context.Cause(ctx), ErrCanceledByAdmin) {
		t.Fatal("lost admin cancellation cause")
	}
	snapshot := registry.Snapshot()
	if snapshot.Canceling != 1 || !snapshot.Tasks[0].Canceling || snapshot.Tasks[0].CancellationRequestedAt == nil {
		t.Fatalf("canceling snapshot = %#v", snapshot)
	}
	handle.Finish()
	second, found := registry.Cancel(handle.id)
	if !found || second.Status != "already_canceled" {
		t.Fatalf("repeated cancel = %#v, found=%t", second, found)
	}
	clock.Advance(canceledTombstoneTTL + time.Second)
	if _, found = registry.Cancel(handle.id); found {
		t.Fatal("expired cancel tombstone remained addressable")
	}
}

func TestChatGPTWebImageTaskRegistryMarksLongRunningTasksWithoutCanceling(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 8, 26, 2, 0, 0, 0, time.UTC)}
	registry := NewRegistry(clock.Now)
	ctx, handle := registry.Begin(t.Context(), "auth-b")
	clock.Advance(warningAge + time.Second)
	snapshot := registry.Snapshot()
	if snapshot.ActiveOver15Min != 1 || !snapshot.Tasks[0].Over15Minutes || snapshot.Tasks[0].Canceling {
		t.Fatalf("long-running snapshot = %#v", snapshot)
	}
	select {
	case <-ctx.Done():
		t.Fatal("diagnostic warning canceled the task")
	default:
	}
	handle.Finish()
}

func TestChatGPTWebImageTaskRegistryBoundsCanceledTombstones(t *testing.T) {
	clock := &testClock{now: time.Date(2026, 8, 26, 2, 0, 0, 0, time.UTC)}
	registry := NewRegistry(clock.Now)
	for index := 0; index < canceledTombstoneMax+10; index++ {
		_, handle := registry.Begin(t.Context(), "auth")
		if _, found := registry.Cancel(handle.id); !found {
			t.Fatalf("cancel task %d was not found", index)
		}
		handle.Finish()
	}
	if got := len(registry.canceled); got != canceledTombstoneMax {
		t.Fatalf("canceled tombstones = %d, want %d", got, canceledTombstoneMax)
	}
	if got := len(registry.canceledOrder); got != canceledTombstoneMax {
		t.Fatalf("canceled order = %d, want %d", got, canceledTombstoneMax)
	}
}

func TestShutdownAndLateProgressStayLocal(t *testing.T) {
	a, b := NewRegistry(nil), NewRegistry(nil)
	defer b.Close()
	ctx, first := a.Begin(t.Context(), "shared")
	peer, second := b.Begin(t.Context(), "shared")
	defer second.Finish()
	if a.Snapshot().Tasks[0].CredentialFingerprint == b.Snapshot().Tasks[0].CredentialFingerprint {
		t.Fatal("shared credential fingerprint")
	}
	a.Close()
	first.SetBootstrapAttempt(3, 4)
	first.Finish()
	a.Close()
	late, handle := a.Begin(t.Context(), "late")
	if !errors.Is(ctx.Err(), context.Canceled) || !errors.Is(late.Err(), context.Canceled) || handle != nil || peer.Err() != nil || a.Snapshot().Active != 0 || b.Snapshot().Active != 1 {
		t.Fatal("task crossed registry lifetime")
	}
}
