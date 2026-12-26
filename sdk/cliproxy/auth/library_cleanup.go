package auth

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

const LibraryCleanupMaxTargets = 50000

type LibraryCleanupExecutor interface {
	CleanupLibrary(context.Context, *Auth, func(chatgptwebauth.LibraryCleanupProgress)) (chatgptwebauth.LibraryCleanupProgress, error)
}

type AutomaticLibraryCleanupExecutor interface {
	CleanupLibraryWhenFull(context.Context, *Auth, int64, func(chatgptwebauth.LibraryCleanupProgress)) (chatgptwebauth.LibraryCleanupProgress, error)
}

type LibraryCleanupTarget struct {
	Name          string
	AuthID        string
	InstanceID    string
	requiredBytes *int64
}

type LibraryCleanupResult struct {
	Name string `json:"name"`
	chatgptwebauth.LibraryCleanupProgress
	ErrorCode    string `json:"error_code,omitempty"`
	FailureStage string `json:"failure_stage,omitempty"`
	HTTPStatus   int    `json:"http_status,omitempty"`
}

type LibraryCleanupTask struct {
	ID                   string                 `json:"id"`
	State                string                 `json:"state"`
	Source               string                 `json:"source"`
	Concurrency          int                    `json:"concurrency"`
	StartedAt            time.Time              `json:"started_at"`
	FinishedAt           *time.Time             `json:"finished_at,omitempty"`
	Results              []LibraryCleanupResult `json:"results"`
	TotalCredentials     int                    `json:"total_credentials"`
	ProcessedCredentials int                    `json:"processed_credentials"`
	DeletedFiles         int                    `json:"deleted_files"`
	Page                 int                    `json:"page"`
}

// LibraryCleanupManager is the shared admission gate for one Manager. Reading
// a snapshot never transfers ownership. A job owns only its own results and
// cancellation, so a late observer cannot update a subsequent task.
type LibraryCleanupManager struct {
	mu             sync.Mutex
	bound          bool
	closed         bool
	job            *libraryCleanupJob
	automatic      map[string]time.Time
	automaticStore <-chan struct{}
}

func (m *Manager) LibraryCleanup() *LibraryCleanupManager {
	if gate := m.libraryCleanup.Load(); gate != nil {
		return gate
	}
	fresh := &LibraryCleanupManager{bound: true}
	if m.libraryCleanup.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return m.libraryCleanup.Load()
}

func webMembershipChanged(previous, next *Auth) bool {
	if previous != nil && next != nil && previous.instanceState == next.instanceState &&
		previous.instanceID == next.instanceID && previous.Provider == next.Provider && previous.FileName == next.FileName {
		return false
	}
	return previous != nil && strings.EqualFold(previous.Provider, chatgptwebauth.Provider) ||
		next != nil && strings.EqualFold(next.Provider, chatgptwebauth.Provider)
}

// LibraryCleanupRevision detects a changed selection while a destructive
// request is being read. Status updates and ordinary index rebuilds do not
// invalidate it. Take the last reading after resolving runtime instances.
func (m *Manager) LibraryCleanupRevision() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.credentials.webMembership
}

func (m *LibraryCleanupManager) currentJob() *libraryCleanupJob {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.job
}

func (m *LibraryCleanupManager) Snapshot() *LibraryCleanupTask {
	return m.currentJob().snapshot(0)
}

func (m *LibraryCleanupManager) PublicSnapshot(page int) *LibraryCleanupTask {
	return m.currentJob().snapshot(max(1, page))
}

func (m *LibraryCleanupManager) Done() <-chan struct{} {
	if job := m.currentJob(); job != nil {
		return job.done
	}
	return nil
}

func (m *LibraryCleanupManager) Start(targets []LibraryCleanupTarget, concurrency int, manager *Manager) (*LibraryCleanupTask, error) {
	task, _, err := m.StartForBinding(context.Background(), targets, concurrency, manager)
	return task, err
}

// StartForBinding ties an accepted manual cleanup to the originating
// credential binding, independent of the initiating HTTP request. The returned
// channel belongs to that job even if a different task starts immediately.
func (m *LibraryCleanupManager) StartForBinding(binding context.Context, targets []LibraryCleanupTarget, concurrency int, manager *Manager) (*LibraryCleanupTask, <-chan struct{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, err := m.startLocked(binding, targets, concurrency, manager, "")
	if err != nil {
		return nil, nil, err
	}
	return task, m.job.done, nil
}

func (m *LibraryCleanupManager) startLocked(binding context.Context, targets []LibraryCleanupTarget, concurrency int, manager *Manager, automaticKey string) (*LibraryCleanupTask, error) {
	if manager == nil || len(targets) == 0 || len(targets) > LibraryCleanupMaxTargets || concurrency < 1 || concurrency > 32 {
		return nil, errors.New("invalid library cleanup task")
	}
	if m.closed {
		return nil, errors.New("library cleanup is shutting down")
	}
	if m.job != nil && !m.job.finished() {
		return nil, ErrAuthMaintenanceBusy
	}
	if binding == nil || binding.Err() != nil {
		return nil, context.Canceled
	}
	store, err := manager.validateCleanupTargets(binding, m, targets)
	if err != nil {
		return nil, err
	}
	if store.Err() != nil || binding.Err() != nil {
		return nil, context.Canceled
	}
	source := "manual"
	if automaticKey != "" {
		if !m.automaticAllowedLocked(store, automaticKey) {
			return nil, ErrAuthMaintenanceBusy
		}
		source = "automatic"
	}
	targets = append([]LibraryCleanupTarget(nil), targets...)
	job := newLibraryCleanupJob(binding, store, targets, concurrency, source)
	initial := job.snapshot(1)
	if initial == nil {
		job.finish()
		return nil, context.Canceled
	}
	if automaticKey != "" {
		if m.automatic == nil {
			m.automatic = make(map[string]time.Time)
		}
		m.automatic[automaticKey] = time.Now().Add(10 * time.Minute)
	}
	m.job = job
	go job.run(targets, concurrency, manager.runMaintenance)
	return initial, nil
}

// Validate the complete selection before publishing a job. Each worker
// rechecks the runtime instance under the reservation lock at admission.
func (m *Manager) validateCleanupTargets(binding context.Context, gate *LibraryCleanupManager, targets []LibraryCleanupTarget) (context.Context, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.checkStoreCondition(binding); err != nil {
		return nil, err
	}
	if gate.bound && m.libraryCleanup.Load() != gate {
		return nil, errors.New("library cleanup belongs to another manager")
	}
	for _, target := range targets {
		auth := m.credentials.get(target.AuthID)
		if auth == nil || !strings.EqualFold(auth.Provider, chatgptwebauth.Provider) {
			return nil, errors.New("library cleanup requires ChatGPT Web credentials")
		}
		if target.InstanceID == "" || target.InstanceID != auth.instanceID || auth.RuntimeInstanceRetired() {
			return nil, errors.New("credential changed before cleanup")
		}
	}
	if !m.executors.life.running() {
		return nil, errors.New("auth manager executors are closed")
	}
	// Preserve the SDK's zero-value constructor without creating a second
	// task registry. gate.mu is held throughout admission and publication.
	if !gate.bound {
		if !m.libraryCleanup.CompareAndSwap(nil, gate) {
			return nil, errors.New("use the manager's existing library cleanup gate")
		}
		gate.bound = true
	}
	if m.storage.lifetime == nil {
		return context.Background(), nil
	}
	return m.storage.lifetime, nil
}

func (m *LibraryCleanupManager) Cancel(id string) (*LibraryCleanupTask, bool) {
	job := m.currentJob()
	if job == nil || job.task.ID != id || job.expired() {
		return nil, false
	}
	job.stop()
	snapshot := job.snapshot(1)
	return snapshot, snapshot != nil
}

func (m *LibraryCleanupManager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	m.closed = true
	job := m.job
	m.mu.Unlock()
	if job == nil || job.finished() {
		return nil
	}
	job.stop()
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-job.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ScheduleAutomatic never waits on the current execution lease, replays a request,
// or builds an unbounded queue. Manual and automatic jobs share the same gate.
func (m *LibraryCleanupManager) ScheduleAutomatic(auth *Auth, requiredBytes int64, manager *Manager) bool {
	if manager == nil || auth == nil || auth.Provider != "chatgpt-web" || auth.RuntimeInstanceID() == "" || requiredBytes < 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	identity := ChatGPTWebCredentialIdentity(auth)
	if identity == "" {
		identity = auth.ID
	}
	name := auth.FileName
	if name == "" {
		name = auth.ID
	}
	target := LibraryCleanupTarget{Name: name, AuthID: auth.ID, InstanceID: auth.RuntimeInstanceID(), requiredBytes: &requiredBytes}
	_, err := m.startLocked(context.Background(), []LibraryCleanupTarget{target}, 1, manager, identity)
	return err == nil
}

// Called only after validating ownership. Failed submissions must not
// reset another manager's cooldowns, even when their store IDs differ.
func (m *LibraryCleanupManager) automaticAllowedLocked(store context.Context, identity string) bool {
	if m.automaticStore != store.Done() {
		m.automatic = nil
		m.automaticStore = store.Done()
	}
	now := time.Now()
	for id, until := range m.automatic {
		if !now.Before(until) {
			delete(m.automatic, id)
		}
	}
	_, exists := m.automatic[identity]
	return !exists && len(m.automatic) < 1024
}

func LibraryCleanupError(err error) (string, int) {
	if errors.Is(err, context.Canceled) {
		return "request_canceled", 0
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "network_timeout", 0
	}
	if errors.Is(err, ErrAuthMaintenanceBusy) {
		return "maintenance_busy", 0
	}
	var coder interface{ StatusCode() int }
	if errors.As(err, &coder) {
		status := coder.StatusCode()
		category := "request_failed"
		switch {
		case status == 401:
			category = "authentication_failed"
		case status == 403:
			category = "permission_denied"
		case status == 404:
			category = "not_found"
		case status == 429:
			category = "rate_limited"
		case status == 451:
			category = "access_restricted"
		case status >= 500:
			category = "upstream_error"
		case status >= 400:
			category = "request_rejected"
		}
		return category, status
	}
	return "library_cleanup_failed", 0
}
