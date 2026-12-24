package management

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const (
	chatGPTWebLoginTaskMaxBodyBytes = 1 << 20
	chatGPTWebLoginTaskMaxAccounts  = 500
	chatGPTWebLoginTaskMaxLineBytes = 16 << 10
	chatGPTWebLoginTaskWorkers      = 4
	chatGPTWebLoginTaskMaxRetained  = 100
	chatGPTWebLoginTaskRetention    = 24 * time.Hour
	chatGPTWebManualReloginRetrySec = 5

	chatGPTWebLoginTaskQueued              = "queued"
	chatGPTWebLoginTaskRunning             = "running"
	chatGPTWebLoginTaskCanceling           = "canceling"
	chatGPTWebLoginTaskCompleted           = "completed"
	chatGPTWebLoginTaskCompletedWithErrors = "completed_with_errors"
	chatGPTWebLoginTaskCanceled            = "canceled"

	chatGPTWebLoginResultQueued   = "queued"
	chatGPTWebLoginResultRunning  = "running"
	chatGPTWebLoginResultCommit   = "committing"
	chatGPTWebLoginResultSuccess  = "success"
	chatGPTWebLoginResultFailed   = "failed"
	chatGPTWebLoginResultCanceled = "canceled"
)

var (
	errChatGPTWebLoginTaskCapacity       = errors.New("too many retained chatgpt web login tasks")
	errChatGPTWebLoginTaskClosed         = errors.New("chatgpt web login task manager is closed")
	errChatGPTWebManualReloginCapacity   = errors.New("chatgpt web manual re-login capacity is full")
	errChatGPTWebLoginEmailBusy          = errors.New("chatgpt web account already has an active login operation")
	errChatGPTWebCredentialChanged       = errors.New("chatgpt web credential changed before persistence")
	errChatGPTWebCredentialIDOwned       = errors.New("chatgpt web credential ID is already owned")
	errChatGPTWebCredentialIdentityOwned = errors.New("chatgpt web account identity is already owned")
	errChatGPTWebCredentialMultiple      = errors.New("multiple chatgpt web credentials use this email")
	errChatGPTWebCredentialLookup        = errors.New("chatgpt web credential lookup failed")
)

type chatGPTWebManagementExecutor interface {
	BeginLoginOperation(context.Context, string) (context.Context, func(), error)
	Login(context.Context, chatgptwebauth.LoginInput) (*chatgptwebauth.Credential, error)
	ReloginCurrent(context.Context, *coreauth.Auth) (*coreauth.Auth, bool, error)
}

type chatGPTWebLoginProxyState interface {
	LoginProxySnapshot() chatgptwebauth.LoginProxyConfig
}

type chatGPTWebImportExecutor interface {
	BeginLoginOperation(context.Context, string) (context.Context, func(), error)
	NormalizeImportedCredential(context.Context, *chatgptwebauth.Credential, string) (*chatgptwebauth.Credential, error)
	FetchModels(context.Context, *coreauth.Auth) ([]chatgptwebauth.CatalogModel, error)
}

type chatGPTWebConversionExecutor interface {
	BeginLoginOperation(context.Context, string) (context.Context, func(), error)
	FetchModels(context.Context, *coreauth.Auth) ([]chatgptwebauth.CatalogModel, error)
}

type chatGPTWebLoginInput struct {
	Line       int
	Email      string
	Password   string
	TOTPSecret string
	TargetName string
}

type chatGPTWebLoginTaskResult struct {
	Line               int    `json:"line"`
	Email              string `json:"email"`
	Status             string `json:"status"`
	Name               string `json:"name,omitempty"`
	AuthIndex          string `json:"auth_index,omitempty"`
	LifecycleState     string `json:"lifecycle_state,omitempty"`
	ErrorCategory      string `json:"error_category,omitempty"`
	Error              string `json:"error,omitempty"`
	HTTPStatus         int    `json:"http_status,omitempty"`
	UpstreamHTTPStatus int    `json:"upstream_http_status,omitempty"`
	FailureStage       string `json:"failure_stage,omitempty"`
	Attempts           int    `json:"attempts,omitempty"`
}

type chatGPTWebLoginTask struct {
	ID          string                      `json:"id"`
	State       string                      `json:"state"`
	CreatedAt   time.Time                   `json:"created_at"`
	StartedAt   *time.Time                  `json:"started_at,omitempty"`
	CompletedAt *time.Time                  `json:"completed_at,omitempty"`
	Total       int                         `json:"total"`
	Processed   int                         `json:"processed"`
	Succeeded   int                         `json:"succeeded"`
	Failed      int                         `json:"failed"`
	Canceled    int                         `json:"canceled"`
	Results     []chatGPTWebLoginTaskResult `json:"results"`

	credentialTaskLease
	emails []string
}

type chatGPTWebLoginTaskManager struct {
	mu           sync.Mutex
	tasks        map[string]*chatGPTWebLoginTask
	activeEmails map[string]string
	slots        chan struct{}
	now          func() time.Time
	rootCtx      context.Context
	rootCancel   context.CancelFunc
	workers      sync.WaitGroup
	shutdownOnce sync.Once
	shutdownDone chan struct{}
	closed       bool
	manualActive int

	manualPersistMu   sync.Mutex
	manualJournalPath string
	manualOperations  map[string]*chatGPTWebManualReloginOperationRecord
	manualLatest      map[string]string
	manualIdempotency map[string]string
}

func newChatGPTWebLoginTaskManager() *chatGPTWebLoginTaskManager {
	rootCtx, rootCancel := context.WithCancel(context.Background())
	return &chatGPTWebLoginTaskManager{
		tasks:             make(map[string]*chatGPTWebLoginTask),
		activeEmails:      make(map[string]string),
		slots:             make(chan struct{}, chatGPTWebLoginTaskWorkers),
		now:               time.Now,
		rootCtx:           rootCtx,
		rootCancel:        rootCancel,
		shutdownDone:      make(chan struct{}),
		manualOperations:  make(map[string]*chatGPTWebManualReloginOperationRecord),
		manualLatest:      make(map[string]string),
		manualIdempotency: make(map[string]string),
	}
}

func (h *Handler) chatGPTWebTaskManager() *chatGPTWebLoginTaskManager {
	if h == nil {
		return nil
	}
	return h.tasks.ready().logins
}

func (m *chatGPTWebLoginTaskManager) create(owner context.Context, inputs []chatGPTWebLoginInput) (*chatGPTWebLoginTask, context.Context, error) {
	if m == nil {
		return nil, nil, errors.New("chatgpt web login task manager is unavailable")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pruneLocked()
	if m.closed {
		return nil, nil, errChatGPTWebLoginTaskClosed
	}
	if owner == nil || owner.Err() != nil {
		return nil, nil, errCredentialOwnerChanged
	}
	if len(m.tasks) >= chatGPTWebLoginTaskMaxRetained {
		m.pruneOldestTerminalLocked(len(m.tasks) - chatGPTWebLoginTaskMaxRetained + 1)
		if len(m.tasks) >= chatGPTWebLoginTaskMaxRetained {
			return nil, nil, errChatGPTWebLoginTaskCapacity
		}
	}

	id := uuid.NewString()
	emails := make([]string, 0, len(inputs))
	for _, input := range inputs {
		key := normalizeChatGPTWebLoginEmail(input.Email)
		if owner := m.activeEmails[key]; owner != "" {
			return nil, nil, fmt.Errorf("%w: %s", errChatGPTWebLoginEmailBusy, input.Email)
		}
		emails = append(emails, key)
	}
	for _, email := range emails {
		m.activeEmails[email] = id
	}

	now := m.currentTime()
	ctx, lease := newCredentialTaskLease(m.rootCtx, owner)
	results := make([]chatGPTWebLoginTaskResult, len(inputs))
	for index, input := range inputs {
		results[index] = chatGPTWebLoginTaskResult{
			Line:   input.Line,
			Email:  input.Email,
			Status: chatGPTWebLoginResultQueued,
		}
	}
	task := &chatGPTWebLoginTask{
		ID:                  id,
		State:               chatGPTWebLoginTaskQueued,
		CreatedAt:           now,
		Total:               len(inputs),
		Results:             results,
		credentialTaskLease: lease,
		emails:              emails,
	}
	m.tasks[id] = task
	m.workers.Add(1)
	return cloneChatGPTWebLoginTask(task), ctx, nil
}

func (m *chatGPTWebLoginTaskManager) start(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	task := m.tasks[id]
	if task == nil || task.expired() || task.State != chatGPTWebLoginTaskQueued {
		return false
	}
	now := m.currentTime()
	task.State = chatGPTWebLoginTaskRunning
	task.StartedAt = &now
	return true
}

func (m *chatGPTWebLoginTaskManager) markRunning(id string, index int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	task := m.tasks[id]
	if task == nil || task.expired() || index < 0 || index >= len(task.Results) || task.State != chatGPTWebLoginTaskRunning || task.Results[index].Status != chatGPTWebLoginResultQueued {
		return false
	}
	task.Results[index].Status = chatGPTWebLoginResultRunning
	return true
}

func (m *chatGPTWebLoginTaskManager) beginCommit(id string, index int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	task := m.tasks[id]
	if m.closed || task == nil || task.expired() || index < 0 || index >= len(task.Results) || task.State != chatGPTWebLoginTaskRunning || task.Results[index].Status != chatGPTWebLoginResultRunning {
		return false
	}
	task.Results[index].Status = chatGPTWebLoginResultCommit
	return true
}

func (m *chatGPTWebLoginTaskManager) setResult(id string, index int, result chatGPTWebLoginTaskResult) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task := m.tasks[id]
	if task == nil || index < 0 || index >= len(task.Results) {
		return
	}
	previous := task.Results[index].Status
	if previous != chatGPTWebLoginResultQueued && previous != chatGPTWebLoginResultRunning && previous != chatGPTWebLoginResultCommit {
		return
	}
	task.Results[index] = result
	task.Processed++
	switch result.Status {
	case chatGPTWebLoginResultSuccess:
		task.Succeeded++
	case chatGPTWebLoginResultCanceled:
		task.Canceled++
	default:
		task.Failed++
	}
}

func (m *chatGPTWebLoginTaskManager) finish(id string, canceled bool) {
	m.mu.Lock()
	task := m.tasks[id]
	if task == nil || isTerminalChatGPTWebLoginTaskState(task.State) {
		m.mu.Unlock()
		return
	}
	if canceled || task.State == chatGPTWebLoginTaskCanceling {
		for index := range task.Results {
			if task.Results[index].Status != chatGPTWebLoginResultQueued && task.Results[index].Status != chatGPTWebLoginResultRunning {
				continue
			}
			task.Results[index].Status = chatGPTWebLoginResultCanceled
			task.Processed++
			task.Canceled++
		}
	}
	if task.Canceled > 0 {
		task.State = chatGPTWebLoginTaskCanceled
	} else if task.Failed > 0 {
		task.State = chatGPTWebLoginTaskCompletedWithErrors
	} else {
		task.State = chatGPTWebLoginTaskCompleted
	}
	now := m.currentTime()
	task.CompletedAt = &now
	cancel := task.cancel
	task.cancel = nil
	m.releaseTaskEmailsLocked(task)
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (m *chatGPTWebLoginTaskManager) get(id string) (*chatGPTWebLoginTask, bool) {
	if m == nil {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pruneLocked()
	task := m.tasks[strings.TrimSpace(id)]
	if task == nil || task.expired() {
		return nil, false
	}
	return cloneChatGPTWebLoginTask(task), true
}

func (m *chatGPTWebLoginTaskManager) cancelTask(id string) (*chatGPTWebLoginTask, bool) {
	if m == nil {
		return nil, false
	}
	m.mu.Lock()
	m.pruneLocked()
	task := m.tasks[strings.TrimSpace(id)]
	if task == nil || task.expired() {
		m.mu.Unlock()
		return nil, false
	}
	if isTerminalChatGPTWebLoginTaskState(task.State) {
		snapshot := cloneChatGPTWebLoginTask(task)
		m.mu.Unlock()
		return snapshot, true
	}
	task.State = chatGPTWebLoginTaskCanceling
	cancel := task.cancel
	snapshot := cloneChatGPTWebLoginTask(task)
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return snapshot, true
}

func (m *chatGPTWebLoginTaskManager) prune() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.pruneLocked()
	m.mu.Unlock()
}

func (m *chatGPTWebLoginTaskManager) reserveEmail(email, owner string) error {
	if m == nil {
		return errors.New("chatgpt web login task manager is unavailable")
	}
	key := normalizeChatGPTWebLoginEmail(email)
	m.mu.Lock()
	defer m.mu.Unlock()
	if current := m.activeEmails[key]; current != "" {
		return fmt.Errorf("%w: %s", errChatGPTWebLoginEmailBusy, email)
	}
	m.activeEmails[key] = owner
	return nil
}

func (m *chatGPTWebLoginTaskManager) releaseEmail(email, owner string) {
	if m == nil {
		return
	}
	key := normalizeChatGPTWebLoginEmail(email)
	m.mu.Lock()
	if m.activeEmails[key] == owner {
		delete(m.activeEmails, key)
	}
	m.mu.Unlock()
}

func (m *chatGPTWebLoginTaskManager) releaseTaskEmailsLocked(task *chatGPTWebLoginTask) {
	if task == nil {
		return
	}
	for _, email := range task.emails {
		if m.activeEmails[email] == task.ID {
			delete(m.activeEmails, email)
		}
	}
	task.emails = nil
}

func (m *chatGPTWebLoginTaskManager) pruneLocked() {
	cutoff := m.currentTime().Add(-chatGPTWebLoginTaskRetention)
	for id, task := range m.tasks {
		if task == nil {
			delete(m.tasks, id)
			continue
		}
		if task.CompletedAt != nil && (task.expired() || task.CompletedAt.Before(cutoff)) {
			m.releaseTaskEmailsLocked(task)
			delete(m.tasks, id)
		}
	}
}

func (m *chatGPTWebLoginTaskManager) pruneOldestTerminalLocked(count int) {
	for count > 0 {
		var oldest *chatGPTWebLoginTask
		for _, task := range m.tasks {
			if task == nil || task.CompletedAt == nil || !isTerminalChatGPTWebLoginTaskState(task.State) {
				continue
			}
			if oldest == nil || task.CompletedAt.Before(*oldest.CompletedAt) {
				oldest = task
			}
		}
		if oldest == nil {
			return
		}
		m.releaseTaskEmailsLocked(oldest)
		delete(m.tasks, oldest.ID)
		count--
	}
}

func (m *chatGPTWebLoginTaskManager) acquireSlot(ctx context.Context) bool {
	if m == nil {
		return false
	}
	select {
	case m.slots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (m *chatGPTWebLoginTaskManager) lifecycleContext() context.Context {
	if m == nil {
		return context.Background()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rootCtx == nil {
		return context.Background()
	}
	return m.rootCtx
}

func (m *chatGPTWebLoginTaskManager) beginManualOperation(ctx context.Context, limit int) (context.Context, func(), error) {
	if m == nil {
		return nil, nil, errors.New("chatgpt web login task manager is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if errContext := ctx.Err(); errContext != nil {
		return nil, nil, errContext
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, nil, errChatGPTWebLoginTaskClosed
	}
	if limit < 1 || m.manualActive >= limit {
		m.mu.Unlock()
		return nil, nil, errChatGPTWebManualReloginCapacity
	}
	rootCtx := m.rootCtx
	m.manualActive++
	m.workers.Add(1)
	m.mu.Unlock()

	operationCtx, cancel := context.WithCancel(ctx)
	stopRootCancel := context.AfterFunc(rootCtx, cancel)
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			m.mu.Lock()
			if m.manualActive > 0 {
				m.manualActive--
			}
			m.mu.Unlock()
			stopRootCancel()
			cancel()
			m.workers.Done()
		})
	}
	if errContext := operationCtx.Err(); errContext != nil {
		release()
		return nil, nil, errContext
	}
	return operationCtx, release, nil
}

func (m *chatGPTWebLoginTaskManager) releaseSlot() {
	if m != nil {
		<-m.slots
	}
}

func (m *chatGPTWebLoginTaskManager) taskDone() {
	if m != nil {
		m.workers.Done()
	}
}

func (m *chatGPTWebLoginTaskManager) shutdown(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.shutdownOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		if m.rootCancel != nil {
			m.rootCancel()
		}
		m.mu.Unlock()
		go func() {
			m.workers.Wait()
			close(m.shutdownDone)
		}()
	})
	if ctx == nil {
		<-m.shutdownDone
		return nil
	}
	select {
	case <-m.shutdownDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *chatGPTWebLoginTaskManager) currentTime() time.Time {
	if m != nil && m.now != nil {
		return m.now().UTC()
	}
	return time.Now().UTC()
}

func cloneChatGPTWebLoginTask(task *chatGPTWebLoginTask) *chatGPTWebLoginTask {
	if task == nil {
		return nil
	}
	clone := *task
	clone.credentialTaskLease = credentialTaskLease{}
	clone.emails = nil
	clone.Results = append([]chatGPTWebLoginTaskResult(nil), task.Results...)
	if task.StartedAt != nil {
		startedAt := *task.StartedAt
		clone.StartedAt = &startedAt
	}
	if task.CompletedAt != nil {
		completedAt := *task.CompletedAt
		clone.CompletedAt = &completedAt
	}
	return &clone
}

func isTerminalChatGPTWebLoginTaskState(state string) bool {
	return state == chatGPTWebLoginTaskCompleted || state == chatGPTWebLoginTaskCompletedWithErrors || state == chatGPTWebLoginTaskCanceled
}

func normalizeChatGPTWebLoginEmail(email string) string {
	return chatgptwebauth.NormalizeEmail(email)
}

func normalizeChatGPTWebCredentialTargetName(value string) (string, error) {
	name := strings.TrimSpace(value)
	if name == "" {
		return "", nil
	}
	if !strings.HasSuffix(strings.ToLower(name), ".json") {
		name += ".json"
	}
	if isUnsafeAuthFileName(name) || strings.ContainsRune(name, 0) || len(name) > 255 {
		return "", errors.New("custom credential name is invalid")
	}
	return name, nil
}
