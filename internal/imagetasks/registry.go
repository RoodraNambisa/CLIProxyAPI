// Package imagetasks tracks active image operations for a single executor.
// It stores only diagnostic metadata and cancellation handles.
package imagetasks

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	warningAge           = 15 * time.Minute
	canceledTombstoneTTL = 10 * time.Minute
	canceledTombstoneMax = 2048
)

// Snapshot contains only bounded, non-sensitive task data.
type Snapshot struct {
	ID                          string     `json:"id"`
	Status                      string     `json:"status"`
	Stage                       string     `json:"stage"`
	BootstrapAttempt            int        `json:"bootstrap_attempt,omitempty"`
	BootstrapMaxAttempts        int        `json:"bootstrap_max_attempts,omitempty"`
	StartedAt                   time.Time  `json:"started_at"`
	DurationMilliseconds        int64      `json:"duration_milliseconds"`
	LastProgressAt              time.Time  `json:"last_progress_at"`
	LastProgressAgeMilliseconds int64      `json:"last_progress_age_milliseconds"`
	LastPollCompletedAt         *time.Time `json:"last_poll_completed_at,omitempty"`
	PollsInFlight               int        `json:"polls_in_flight"`
	CredentialFingerprint       string     `json:"credential_fingerprint"`
	Canceling                   bool       `json:"canceling"`
	CancellationRequestedAt     *time.Time `json:"cancellation_requested_at,omitempty"`
	Over15Minutes               bool       `json:"over_15_minutes"`
}

// ListSnapshot is the management view of active tasks.
type ListSnapshot struct {
	CollectedAt      time.Time  `json:"collected_at"`
	Active           int        `json:"active"`
	Canceling        int        `json:"canceling"`
	ActiveOver15Min  int        `json:"active_over_15_minutes"`
	RegistryCapacity int        `json:"registry_capacity"`
	Tasks            []Snapshot `json:"tasks"`
}

// CancelResult describes an idempotent management cancel.
type CancelResult struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

type task struct {
	id                    string
	stage                 string
	bootstrapAttempt      int
	bootstrapMaxAttempts  int
	startedAt             time.Time
	lastProgressAt        time.Time
	lastPollCompletedAt   time.Time
	credentialFingerprint string
	pollsInFlight         int
	canceling             bool
	cancellationAt        time.Time
	cancel                context.CancelCauseFunc
}

type Registry struct {
	salt          string
	mu            sync.Mutex
	active        map[string]*task
	canceled      map[string]time.Time
	canceledOrder []string
	now           func() time.Time
}

type Handle struct {
	registry *Registry
	id       string
	once     sync.Once
}

type taskKey struct{}

var ErrCanceledByAdmin = errors.New("chatgpt web image task canceled by administrator")

// NewRegistry accepts an optional clock for deterministic duration tests.
func NewRegistry(now func() time.Time) *Registry {
	if now == nil {
		now = time.Now
	}
	return &Registry{
		salt:     uuid.NewString(),
		active:   make(map[string]*task),
		canceled: make(map[string]time.Time),
		now:      now,
	}
}

// Begin returns an already canceled context and no handle after Close.
func (registry *Registry) Begin(ctx context.Context, authID string) (context.Context, *Handle) {
	if ctx == nil {
		ctx = context.Background()
	}
	taskCtx, cancel := context.WithCancelCause(ctx)
	id := uuid.NewString()
	now := registry.now()
	entry := &task{
		id:                    id,
		stage:                 "preparing",
		startedAt:             now,
		lastProgressAt:        now,
		credentialFingerprint: registry.fingerprint(authID),
		cancel:                cancel,
	}
	registry.mu.Lock()
	if registry.active == nil {
		registry.mu.Unlock()
		cancel(context.Canceled)
		return taskCtx, nil
	}
	registry.cleanupCanceledLocked(now)
	registry.active[id] = entry
	registry.mu.Unlock()
	handle := &Handle{registry: registry, id: id}
	return context.WithValue(taskCtx, taskKey{}, handle), handle
}

func FromContext(ctx context.Context) *Handle {
	if ctx == nil {
		return nil
	}
	handle, _ := ctx.Value(taskKey{}).(*Handle)
	return handle
}

func WithHandle(ctx context.Context, handle *Handle) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if handle == nil {
		return ctx
	}
	return context.WithValue(ctx, taskKey{}, handle)
}

func SetStage(ctx context.Context, stage string) {
	if handle := FromContext(ctx); handle != nil {
		handle.setStage(stage)
	}
}

func (handle *Handle) SetBootstrapAttempt(attempt, maximum int) {
	if handle == nil || handle.registry == nil {
		return
	}
	handle.registry.mu.Lock()
	defer handle.registry.mu.Unlock()
	if entry := handle.registry.active[handle.id]; entry != nil {
		entry.bootstrapAttempt, entry.bootstrapMaxAttempts = attempt, maximum
	}
}

func BeginPoll(ctx context.Context) func(bool) {
	handle := FromContext(ctx)
	if handle == nil {
		return func(bool) {}
	}
	handle.beginPoll()
	var once sync.Once
	return func(canceled bool) {
		once.Do(func() { handle.finishPoll(canceled) })
	}
}

func (handle *Handle) setStage(stage string) {
	if handle == nil || handle.registry == nil {
		return
	}
	stage = strings.TrimSpace(stage)
	if stage == "" {
		return
	}
	now := handle.registry.now()
	handle.registry.mu.Lock()
	if entry := handle.registry.active[handle.id]; entry != nil && !entry.canceling {
		entry.stage = stage
		entry.lastProgressAt = now
	}
	handle.registry.mu.Unlock()
}

func (handle *Handle) beginPoll() {
	if handle == nil || handle.registry == nil {
		return
	}
	now := handle.registry.now()
	handle.registry.mu.Lock()
	if entry := handle.registry.active[handle.id]; entry != nil {
		entry.pollsInFlight++
		if !entry.canceling {
			entry.stage = "polling"
		}
		entry.lastProgressAt = now
	}
	handle.registry.mu.Unlock()
}

func (handle *Handle) finishPoll(canceled bool) {
	if handle == nil || handle.registry == nil {
		return
	}
	now := handle.registry.now()
	handle.registry.mu.Lock()
	if entry := handle.registry.active[handle.id]; entry != nil {
		entry.pollsInFlight = max(0, entry.pollsInFlight-1)
		entry.lastProgressAt = now
		if !canceled {
			entry.lastPollCompletedAt = now
		}
		if !entry.canceling && entry.pollsInFlight == 0 {
			entry.stage = "poll_wait"
		}
	}
	handle.registry.mu.Unlock()
}

func (handle *Handle) Finish() {
	if handle == nil || handle.registry == nil {
		return
	}
	handle.once.Do(func() {
		handle.registry.mu.Lock()
		entry := handle.registry.active[handle.id]
		delete(handle.registry.active, handle.id)
		handle.registry.mu.Unlock()
		if entry != nil && entry.cancel != nil && !entry.canceling {
			entry.cancel(nil)
		}
	})
}

func (registry *Registry) Snapshot() ListSnapshot {
	now := registry.now()
	registry.mu.Lock()
	registry.cleanupCanceledLocked(now)
	result := ListSnapshot{
		CollectedAt: now.UTC(),
		Active:      len(registry.active),
		Tasks:       make([]Snapshot, 0, len(registry.active)),
	}
	for _, entry := range registry.active {
		duration := max(time.Duration(0), now.Sub(entry.startedAt))
		progressAge := max(time.Duration(0), now.Sub(entry.lastProgressAt))
		snapshot := Snapshot{
			ID:                          entry.id,
			Status:                      "running",
			Stage:                       entry.stage,
			BootstrapAttempt:            entry.bootstrapAttempt,
			BootstrapMaxAttempts:        entry.bootstrapMaxAttempts,
			StartedAt:                   entry.startedAt.UTC(),
			DurationMilliseconds:        duration.Milliseconds(),
			LastProgressAt:              entry.lastProgressAt.UTC(),
			LastProgressAgeMilliseconds: progressAge.Milliseconds(),
			PollsInFlight:               entry.pollsInFlight,
			CredentialFingerprint:       entry.credentialFingerprint,
			Canceling:                   entry.canceling,
			Over15Minutes:               duration >= warningAge,
		}
		if !entry.lastPollCompletedAt.IsZero() {
			completedAt := entry.lastPollCompletedAt.UTC()
			snapshot.LastPollCompletedAt = &completedAt
		}
		if entry.canceling {
			snapshot.Status = "canceling"
			snapshot.Stage = "canceling"
			result.Canceling++
			canceledAt := entry.cancellationAt.UTC()
			snapshot.CancellationRequestedAt = &canceledAt
		}
		if snapshot.Over15Minutes {
			result.ActiveOver15Min++
		}
		result.Tasks = append(result.Tasks, snapshot)
	}
	registry.mu.Unlock()
	sort.Slice(result.Tasks, func(left, right int) bool {
		return result.Tasks[left].StartedAt.Before(result.Tasks[right].StartedAt)
	})
	return result
}

func (registry *Registry) Cancel(id string) (CancelResult, bool) {
	id = strings.TrimSpace(id)
	if id == "" {
		return CancelResult{}, false
	}
	now := registry.now()
	registry.mu.Lock()
	registry.cleanupCanceledLocked(now)
	if entry := registry.active[id]; entry != nil {
		if !entry.canceling {
			entry.canceling = true
			entry.cancellationAt = now
			entry.stage = "canceling"
			entry.lastProgressAt = now
			registry.canceled[id] = now
			registry.canceledOrder = append(registry.canceledOrder, id)
			registry.cleanupCanceledLocked(now)
		}
		cancel := entry.cancel
		registry.mu.Unlock()
		if cancel != nil {
			cancel(ErrCanceledByAdmin)
		}
		return CancelResult{ID: id, Status: "canceling"}, true
	}
	if _, exists := registry.canceled[id]; exists {
		registry.mu.Unlock()
		return CancelResult{ID: id, Status: "already_canceled"}, true
	}
	registry.mu.Unlock()
	return CancelResult{}, false
}

func (registry *Registry) cleanupCanceledLocked(now time.Time) {
	for len(registry.canceledOrder) > 0 {
		id := registry.canceledOrder[0]
		canceledAt, exists := registry.canceled[id]
		if exists && now.Sub(canceledAt) < canceledTombstoneTTL && len(registry.canceled) <= canceledTombstoneMax {
			break
		}
		registry.canceledOrder = registry.canceledOrder[1:]
		delete(registry.canceled, id)
	}
}

func (registry *Registry) fingerprint(authID string) string {
	digest := sha256.Sum256([]byte(registry.salt + "\x00" + strings.TrimSpace(authID)))
	return "auth_" + hex.EncodeToString(digest[:6])
}

// Close detaches entries under the lock, then cancels outside it. Pending
// releases may still arrive but can no longer publish progress.
func (registry *Registry) Close() {
	registry.mu.Lock()
	pending := registry.active
	registry.active = nil
	registry.canceled = nil
	registry.canceledOrder = nil
	registry.mu.Unlock()
	for _, entry := range pending {
		if entry.canceling {
			entry.cancel(ErrCanceledByAdmin)
		} else {
			entry.cancel(context.Canceled)
		}
	}
}
