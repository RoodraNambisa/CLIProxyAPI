package executor

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"sync"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

const (
	chatGPTWebAccountInfoTaskRetention          = 24 * time.Hour
	chatGPTWebAccountInfoTaskMaxKept            = 128
	chatGPTWebAccountInfoExpiredRecoveryBackoff = 5 * time.Minute
	chatGPTWebAccountInfoMaxRetryBackoff        = 30 * time.Minute
	chatGPTWebAccountInfoMaxRetryAfter          = 24 * time.Hour
	chatGPTWebAccountInfoMaxBodyBytes           = 1 << 20
	chatGPTWebAccountInfoDiagnosticBodyMaxBytes = 4 << 10
	chatGPTWebAccountInfoMaxRedirects           = 5
	chatGPTWebAmbiguousImageRecheckCooldown     = 5 * time.Minute
	chatGPTWebAccountInfoPeriodicSchedulePrefix = "periodic:"
)

type chatGPTWebAccountInfoRuntime struct {
	access            accountInfoAccess
	diagnostics       *helps.ChatGPTWebAccountInfoDiagnostics
	rawQuotaResponses *helps.ChatGPTWebAccountInfoRawQuotaResponses

	mu                         sync.Mutex
	cond                       *sync.Cond
	cfg                        config.ResolvedChatGPTWebAccountInfoConfig
	importRefreshEnabled       bool
	queue                      []chatGPTWebAccountInfoWork
	queueHead                  int
	queuedCount                int
	queuedByTarget             map[string]int
	queuedIndicesByTarget      map[string]map[int]struct{}
	tasks                      map[string]*chatGPTWebAccountInfoTaskState
	taskReservations           int
	states                     map[string]chatgptwebauth.AccountInfoAuthRuntimeState
	inflight                   map[string]int
	inflightForce              map[string]int
	inflightTask               map[string]int
	inflightRecovery           map[string]time.Time
	pendingTriggers            map[string]chatGPTWebAccountInfoTriggerMode
	pendingTriggerQueue        []string
	pendingTriggerQueueHead    int
	pendingTriggerQueued       map[string]struct{}
	periodicPendingQueue       []chatgptwebauth.AccountInfoRefreshTarget
	periodicPendingQueueHead   int
	periodicPendingByTarget    map[string]chatgptwebauth.AccountInfoRefreshTarget
	ambiguousImageRecheckAfter map[string]time.Time
	periodicNextAt             time.Time
	periodicGeneration         uint64
	workers                    map[int]chan struct{}
	retiringWorkers            map[int]struct{}
	desiredWorkers             int
	nextID                     int
	busy                       int
	waiting                    int
	authInstances              map[string]string
	runtimeKeysByAuth          map[string]map[string]struct{}
	authEpoch                  map[string]uint64
	authEpochRefs              map[string]int
	schedules                  chatGPTWebAccountInfoScheduleHeap
	scheduled                  map[string]*chatGPTWebAccountInfoSchedule
	scheduledByTarget          map[string]map[string]*chatGPTWebAccountInfoSchedule
	delayedTasks               int
	schedule                   uint64
	wake                       chan struct{}
	periodicWake               chan struct{}
	ctx                        context.Context
	cancel                     context.CancelFunc
	wg                         sync.WaitGroup
	started                    bool
	closed                     bool

	refreshCount      uint64
	retryCount        uint64
	failedCount       uint64
	workSequence      uint64
	lastErrorSequence uint64
	lastError         string
	lastFailure       string
	lastFailureAt     time.Time
	lastSuccessAt     time.Time
	failureCounts     map[string]uint64
	calls             map[string]*chatGPTWebAccountInfoCall
	now               func() time.Time
	random            io.Reader

	beforePersistedRecoveryCommit func()
	beforeAccountInfoExecution    func(chatGPTWebAccountInfoWork, *chatGPTWebAccountInfoCall, bool)
}

func newChatGPTWebAccountInfoRuntime(executor *ChatGPTWebExecutor, cfg *config.Config) *chatGPTWebAccountInfoRuntime {
	return newAccountInfoScheduler(executor.accountInfoAccess(), cfg)
}

func newAccountInfoScheduler(access accountInfoAccess, cfg *config.Config) *chatGPTWebAccountInfoRuntime {
	ctx, cancel := context.WithCancel(context.Background())
	resolved := accountInfoConfigSnapshot(cfg)
	runtime := &chatGPTWebAccountInfoRuntime{
		access:                     access,
		diagnostics:                helps.NewChatGPTWebAccountInfoDiagnostics(resolved.DiagnosticsEnabled),
		rawQuotaResponses:          helps.NewChatGPTWebAccountInfoRawQuotaResponses(resolved.RawQuotaResponseEnabled),
		tasks:                      make(map[string]*chatGPTWebAccountInfoTaskState),
		states:                     make(map[string]chatgptwebauth.AccountInfoAuthRuntimeState),
		queuedByTarget:             make(map[string]int),
		queuedIndicesByTarget:      make(map[string]map[int]struct{}),
		inflight:                   make(map[string]int),
		inflightForce:              make(map[string]int),
		inflightTask:               make(map[string]int),
		inflightRecovery:           make(map[string]time.Time),
		pendingTriggers:            make(map[string]chatGPTWebAccountInfoTriggerMode),
		pendingTriggerQueued:       make(map[string]struct{}),
		periodicPendingByTarget:    make(map[string]chatgptwebauth.AccountInfoRefreshTarget),
		ambiguousImageRecheckAfter: make(map[string]time.Time),
		authInstances:              make(map[string]string),
		runtimeKeysByAuth:          make(map[string]map[string]struct{}),
		authEpoch:                  make(map[string]uint64),
		authEpochRefs:              make(map[string]int),
		workers:                    make(map[int]chan struct{}),
		retiringWorkers:            make(map[int]struct{}),
		scheduled:                  make(map[string]*chatGPTWebAccountInfoSchedule),
		scheduledByTarget:          make(map[string]map[string]*chatGPTWebAccountInfoSchedule),
		calls:                      make(map[string]*chatGPTWebAccountInfoCall),
		failureCounts:              make(map[string]uint64),
		wake:                       make(chan struct{}, 1),
		periodicWake:               make(chan struct{}, 1),
		ctx:                        ctx,
		cancel:                     cancel,
		now:                        time.Now,
		random:                     rand.Reader,
	}
	runtime.cond = sync.NewCond(&runtime.mu)
	runtime.cfg = resolved
	runtime.importRefreshEnabled = chatGPTWebImportAccountInfoRefreshEnabled(cfg)
	return runtime
}

func (runtime *chatGPTWebAccountInfoRuntime) start() {
	if runtime == nil {
		return
	}
	runtime.mu.Lock()
	if runtime.started || runtime.closed {
		runtime.mu.Unlock()
		return
	}
	runtime.started = true
	runtime.resizeWorkersLocked(runtime.cfg.RefreshWorkers)
	runtime.resetPeriodicScheduleLocked()
	runtime.wg.Add(2)
	runtime.mu.Unlock()
	go runtime.schedulerLoop()
	go runtime.periodicLoop()
	runtime.signalPeriodic()
	runtime.restoreRecoverySchedules()
	runtime.restoreImportAccountInfoIntents()
}

func (runtime *chatGPTWebAccountInfoRuntime) restoreImportAccountInfoIntents() {
	if runtime == nil || runtime.access.directory == nil {
		return
	}
	runtime.mu.Lock()
	enabled := !runtime.closed && runtime.cfg.AutomaticRefreshEnabled() && runtime.importRefreshEnabled
	runtime.mu.Unlock()
	if !enabled {
		return
	}
	for _, auth := range runtime.access.directory.ChatGPTWebAuths() {
		if auth == nil || auth.Disabled || auth.Status == cliproxyauth.StatusDisabled || !auth.LifecycleSelectable() ||
			cliproxyauth.ChatGPTWebImportIntent(auth, cliproxyauth.ChatGPTWebImportSessionIntent) {
			continue
		}
		credential, errCredential := chatgptwebauth.ParseCredential(auth.Metadata)
		if errCredential != nil || !credential.ImportAccountInfoPending {
			continue
		}
		runtime.triggerImportDetailed(auth.ID)
	}
}

func chatGPTWebImportAccountInfoRefreshEnabled(cfg *config.Config) bool {
	return cfg != nil && cfg.ChatGPTWeb.Import.Resolved().RefreshAccountInfoAfterUpload
}

func accountInfoConfigSnapshot(cfg *config.Config) config.ResolvedChatGPTWebAccountInfoConfig {
	var resolved config.ResolvedChatGPTWebAccountInfoConfig
	if cfg == nil {
		resolved = (config.ChatGPTWebAccountInfoConfig{}).Resolved()
	} else {
		resolved = cfg.ChatGPTWeb.AccountInfo.Resolved()
	}
	resolved.RefreshWorkers = clampChatGPTWebAccountInfoValue(
		resolved.RefreshWorkers,
		1,
		config.MaxChatGPTWebAccountInfoWorkers,
	)
	resolved.RefreshQueueSize = clampChatGPTWebAccountInfoValue(
		resolved.RefreshQueueSize,
		0,
		config.MaxChatGPTWebAccountInfoQueueSize,
	)
	resolved.RefreshTTLMinutes = clampChatGPTWebAccountInfoValue(
		resolved.RefreshTTLMinutes,
		1,
		config.MaxChatGPTWebAccountInfoTTLMinutes,
	)
	resolved.PeriodicRefreshMinutes = clampChatGPTWebAccountInfoValue(
		resolved.PeriodicRefreshMinutes,
		0,
		config.MaxChatGPTWebAccountInfoPeriodMinutes,
	)
	resolved.RecoveryJitterSeconds = clampChatGPTWebAccountInfoValue(
		resolved.RecoveryJitterSeconds,
		0,
		config.MaxChatGPTWebAccountInfoJitterSeconds,
	)
	resolved.MaxRetries = clampChatGPTWebAccountInfoValue(
		resolved.MaxRetries,
		0,
		config.MaxChatGPTWebAccountInfoRetries,
	)
	return resolved
}

func clampChatGPTWebAccountInfoValue(value, minimum, maximum int) int {
	if value < minimum {
		return minimum
	}
	if value > maximum {
		return maximum
	}
	return value
}

func (runtime *chatGPTWebAccountInfoRuntime) updateConfig(cfg *config.Config) {
	if runtime == nil {
		return
	}
	resolved := accountInfoConfigSnapshot(cfg)
	if runtime.diagnostics != nil {
		runtime.diagnostics.SetEnabled(resolved.DiagnosticsEnabled)
	}
	if runtime.rawQuotaResponses != nil {
		runtime.rawQuotaResponses.SetEnabled(resolved.RawQuotaResponseEnabled)
	}
	runtime.mu.Lock()
	if runtime.closed {
		runtime.mu.Unlock()
		return
	}
	previousEnabled := runtime.cfg.AutomaticRefreshEnabled()
	previousPeriod := runtime.cfg.PeriodicRefreshMinutes
	previousImportRefresh := runtime.importRefreshEnabled
	importEnabled := chatGPTWebImportAccountInfoRefreshEnabled(cfg)
	runtime.cfg = resolved
	runtime.importRefreshEnabled = importEnabled
	resolvedEnabled := resolved.AutomaticRefreshEnabled()
	periodicChanged := previousEnabled != resolvedEnabled || previousPeriod != resolved.PeriodicRefreshMinutes
	if previousImportRefresh && !runtime.importRefreshEnabled {
		runtime.disableImportRefreshLocked()
	}
	if runtime.started {
		if !resolvedEnabled {
			runtime.disableAutomaticRefreshLocked()
		}
		if periodicChanged {
			runtime.resetPeriodicScheduleLocked()
		}
		runtime.resizeWorkersLocked(resolved.RefreshWorkers)
		runtime.drainPendingTriggersLocked()
		runtime.drainPeriodicPendingLocked()
		runtime.cond.Broadcast()
	}
	started := runtime.started
	runtime.mu.Unlock()
	if started {
		runtime.signalScheduler()
		if periodicChanged {
			runtime.signalPeriodic()
		}
		if !previousEnabled && resolvedEnabled {
			runtime.restoreRecoverySchedules()
		}
		if !previousImportRefresh && importEnabled && resolvedEnabled {
			runtime.restoreImportAccountInfoIntents()
		}
	}
}

func (runtime *chatGPTWebAccountInfoRuntime) disableImportRefreshLocked() {
	activeQueue := runtime.queuedWorkLocked()
	filtered := activeQueue[:0]
	for _, work := range activeQueue {
		if work.importOnly {
			runtime.releaseWorkEpochLocked(work)
			continue
		}
		filtered = append(filtered, work)
	}
	runtime.replaceQueuedWorkLocked(filtered)

	keys := make([]string, 0)
	for key, entry := range runtime.scheduled {
		if entry != nil && entry.work.importOnly {
			keys = append(keys, key)
		}
	}
	for _, key := range keys {
		if entry := runtime.removeScheduleLocked(key); entry != nil {
			runtime.releaseWorkEpochLocked(entry.work)
		}
	}
	runtime.cond.Broadcast()
}

func (runtime *chatGPTWebAccountInfoRuntime) disableAutomaticRefreshLocked() {
	if runtime == nil {
		return
	}
	for _, task := range runtime.tasks {
		if task == nil || task.snapshot.Force || task.snapshot.CompletedAt != nil {
			continue
		}
		task.snapshot.State = chatgptwebauth.AccountInfoTaskCanceling
		if task.cancel != nil {
			task.cancel()
		}
	}
	for key, call := range runtime.calls {
		if call == nil || call.completed || runtime.inflightTask[key] > 0 {
			continue
		}
		call.accepting = false
		if call.cancel != nil {
			call.cancel()
		}
	}

	activeQueue := runtime.queuedWorkLocked()
	filtered := activeQueue[:0]
	for _, work := range activeQueue {
		task := runtime.tasks[work.taskID]
		if work.taskID != "" && task != nil && task.snapshot.Force {
			filtered = append(filtered, work)
			continue
		}
		if work.taskID != "" {
			runtime.completeTaskWorkLocked(work, chatGPTWebAccountInfoOutcome{
				status: chatgptwebauth.AccountInfoResultCanceled,
			})
		}
		runtime.releaseWorkEpochLocked(work)
	}
	runtime.replaceQueuedWorkLocked(filtered)

	keys := make([]string, 0, len(runtime.scheduled))
	for key, entry := range runtime.scheduled {
		if entry == nil {
			continue
		}
		task := runtime.tasks[entry.work.taskID]
		if entry.work.taskID != "" && task != nil && task.snapshot.Force {
			continue
		}
		keys = append(keys, key)
	}
	for _, key := range keys {
		entry := runtime.removeScheduleLocked(key)
		if entry == nil {
			continue
		}
		if entry.work.taskID != "" {
			runtime.completeTaskWorkLocked(entry.work, chatGPTWebAccountInfoOutcome{
				status: chatgptwebauth.AccountInfoResultCanceled,
			})
		}
		runtime.releaseWorkEpochLocked(entry.work)
	}
	runtime.clearPendingTriggersLocked()
	runtime.clearPeriodicPendingLocked()
	clear(runtime.ambiguousImageRecheckAfter)
	runtime.removePeriodicSchedulesLocked()
	runtime.periodicNextAt = time.Time{}
	runtime.periodicGeneration++
	runtime.cond.Broadcast()
}

func (runtime *chatGPTWebAccountInfoRuntime) close() {
	if runtime == nil {
		return
	}
	runtime.mu.Lock()
	if runtime.closed {
		runtime.mu.Unlock()
		runtime.wg.Wait()
		return
	}
	runtime.closed = true
	for _, task := range runtime.tasks {
		if task != nil && task.cancel != nil {
			task.cancel()
		}
	}
	for id, stop := range runtime.workers {
		if _, retiring := runtime.retiringWorkers[id]; !retiring {
			close(stop)
		}
	}
	runtime.queue = nil
	runtime.queueHead = 0
	runtime.queuedCount = 0
	clear(runtime.queuedByTarget)
	clear(runtime.queuedIndicesByTarget)
	runtime.periodicNextAt = time.Time{}
	runtime.schedules = nil
	clear(runtime.scheduled)
	for _, call := range runtime.calls {
		if call != nil && call.cancel != nil {
			call.cancel()
		}
	}
	runtime.cond.Broadcast()
	runtime.mu.Unlock()
	runtime.cancel()
	runtime.signalScheduler()
	runtime.signalPeriodic()
	runtime.wg.Wait()
	runtime.mu.Lock()
	clear(runtime.tasks)
	clear(runtime.states)
	clear(runtime.inflight)
	clear(runtime.inflightForce)
	clear(runtime.inflightTask)
	clear(runtime.inflightRecovery)
	runtime.clearPendingTriggersLocked()
	runtime.clearPeriodicPendingLocked()
	clear(runtime.ambiguousImageRecheckAfter)
	clear(runtime.authInstances)
	clear(runtime.runtimeKeysByAuth)
	clear(runtime.authEpoch)
	clear(runtime.authEpochRefs)
	clear(runtime.scheduled)
	clear(runtime.scheduledByTarget)
	clear(runtime.calls)
	clear(runtime.workers)
	clear(runtime.retiringWorkers)
	runtime.mu.Unlock()
}

func (runtime *chatGPTWebAccountInfoRuntime) currentTime() time.Time {
	if runtime != nil && runtime.now != nil {
		return runtime.now()
	}
	return time.Now()
}

// AccountInfoSnapshot returns bounded refresh runtime state.
func (e *ChatGPTWebExecutor) AccountInfoSnapshot() chatgptwebauth.AccountInfoRuntimeSnapshot {
	if e == nil {
		return chatgptwebauth.AccountInfoRuntimeSnapshot{}
	}
	var snapshot chatgptwebauth.AccountInfoRuntimeSnapshot
	if e.accountInfo != nil {
		snapshot = e.accountInfo.snapshot()
	}
	if e.manager != nil {
		snapshot.RequestRefresh = e.manager.ChatGPTWebRequestRefreshSnapshot()
	}
	snapshot.BackgroundRelogin = e.BackgroundReloginSnapshot()
	return snapshot
}

// AccountInfoDiagnosticsSnapshot returns the bounded in-memory failures.
func (e *ChatGPTWebExecutor) AccountInfoDiagnosticsSnapshot() chatgptwebauth.AccountInfoDiagnosticsSnapshot {
	if e == nil || e.accountInfo == nil || e.accountInfo.diagnostics == nil {
		return chatgptwebauth.AccountInfoDiagnosticsSnapshot{
			Capacity: chatgptwebauth.AccountInfoDiagnosticsCapacity,
			Records:  make([]chatgptwebauth.AccountInfoDiagnosticRecord, 0),
		}
	}
	return e.accountInfo.diagnostics.Snapshot()
}

// ClearAccountInfoDiagnostics removes all in-memory failures.
func (e *ChatGPTWebExecutor) ClearAccountInfoDiagnostics() chatgptwebauth.AccountInfoDiagnosticsSnapshot {
	if e == nil || e.accountInfo == nil || e.accountInfo.diagnostics == nil {
		return chatgptwebauth.AccountInfoDiagnosticsSnapshot{
			Capacity: chatgptwebauth.AccountInfoDiagnosticsCapacity,
			Records:  make([]chatgptwebauth.AccountInfoDiagnosticRecord, 0),
		}
	}
	return e.accountInfo.diagnostics.Clear()
}

// AccountInfoRawQuotaResponsesSnapshot returns bounded raw conversation/init responses.
func (e *ChatGPTWebExecutor) AccountInfoRawQuotaResponsesSnapshot() chatgptwebauth.AccountInfoRawQuotaResponsesSnapshot {
	if e == nil || e.accountInfo == nil || e.accountInfo.rawQuotaResponses == nil {
		return chatgptwebauth.AccountInfoRawQuotaResponsesSnapshot{
			Capacity: chatgptwebauth.AccountInfoRawQuotaResponseCapacity,
			MaxBytes: chatgptwebauth.AccountInfoRawQuotaResponseMaxBytes,
			Records:  make([]chatgptwebauth.AccountInfoRawQuotaResponseRecord, 0),
		}
	}
	return e.accountInfo.rawQuotaResponses.Snapshot()
}

// ClearAccountInfoRawQuotaResponses removes all captured raw quota responses.
func (e *ChatGPTWebExecutor) ClearAccountInfoRawQuotaResponses() chatgptwebauth.AccountInfoRawQuotaResponsesSnapshot {
	if e == nil || e.accountInfo == nil || e.accountInfo.rawQuotaResponses == nil {
		return chatgptwebauth.AccountInfoRawQuotaResponsesSnapshot{
			Capacity: chatgptwebauth.AccountInfoRawQuotaResponseCapacity,
			MaxBytes: chatgptwebauth.AccountInfoRawQuotaResponseMaxBytes,
			Records:  make([]chatgptwebauth.AccountInfoRawQuotaResponseRecord, 0),
		}
	}
	return e.accountInfo.rawQuotaResponses.Clear()
}

// HasPassiveAuthInstanceState reports account-info state created outside request execution.
func (e *ChatGPTWebExecutor) HasPassiveAuthInstanceState(authID string, authInstanceID string) bool {
	return e != nil && e.accountInfo != nil && e.accountInfo.hasPassiveAuthState(authID, authInstanceID)
}

// AccountInfoAuthState returns transient state for one credential.
func (e *ChatGPTWebExecutor) AccountInfoAuthState(authID string) chatgptwebauth.AccountInfoAuthRuntimeState {
	if e == nil || e.accountInfo == nil {
		return chatgptwebauth.AccountInfoAuthRuntimeState{}
	}
	return e.accountInfo.authState(authID)
}

// AccountInfoRecoveryStates returns current non-idle recovery states keyed by auth ID.
func (e *ChatGPTWebExecutor) AccountInfoRecoveryStates() map[string]string {
	if e == nil || e.accountInfo == nil {
		return make(map[string]string)
	}
	return e.accountInfo.recoveryStates()
}

// StartAccountInfoRefreshTask queues bounded account profile and quota refreshes.
func (e *ChatGPTWebExecutor) StartAccountInfoRefreshTask(targets []chatgptwebauth.AccountInfoRefreshTarget, force bool) (*chatgptwebauth.AccountInfoRefreshTask, error) {
	if e == nil || e.accountInfo == nil {
		return nil, errors.New("chatgpt web account info is unavailable")
	}
	return e.accountInfo.startTask(targets, force)
}

// AccountInfoRefreshTask returns one task snapshot.
func (e *ChatGPTWebExecutor) AccountInfoRefreshTask(id string) (*chatgptwebauth.AccountInfoRefreshTask, bool) {
	if e == nil || e.accountInfo == nil {
		return nil, false
	}
	return e.accountInfo.task(id)
}

// CancelAccountInfoRefreshTask cancels pending work for one task.
func (e *ChatGPTWebExecutor) CancelAccountInfoRefreshTask(id string) (*chatgptwebauth.AccountInfoRefreshTask, bool) {
	if e == nil || e.accountInfo == nil {
		return nil, false
	}
	return e.accountInfo.cancelTask(id)
}

// TriggerAccountInfoRefresh schedules a provider-owned refresh without a management task.
func (e *ChatGPTWebExecutor) TriggerAccountInfoRefresh(authID string, force bool) bool {
	return e != nil && e.accountInfo != nil && e.accountInfo.trigger(authID, force)
}

// TriggerAccountInfoRefreshState schedules or reuses an instance-bound refresh
// and reports the disposition for management import results.
func (e *ChatGPTWebExecutor) TriggerAccountInfoRefreshState(authID string, force bool) string {
	if e == nil || e.accountInfo == nil {
		return "canceled"
	}
	accepted, reused := e.accountInfo.triggerDetailed(authID, force)
	if !accepted {
		return "canceled"
	}
	if reused {
		return "reused"
	}
	return "queued"
}

// TriggerImportAccountInfoRefreshState schedules upload-only account-info work
// that can be canceled if the post-upload setting is disabled before execution.
func (e *ChatGPTWebExecutor) TriggerImportAccountInfoRefreshState(authID string) string {
	if e == nil || e.accountInfo == nil {
		return "canceled"
	}
	accepted, reused := e.accountInfo.triggerImportDetailed(authID)
	if !accepted {
		return "canceled"
	}
	if reused {
		return "reused"
	}
	return "queued"
}

// TriggerAutomaticAccountInfoRefresh schedules a quota recheck without advancing a pending retry.
func (e *ChatGPTWebExecutor) TriggerAutomaticAccountInfoRefresh(authID string) bool {
	return e != nil && e.accountInfo != nil && e.accountInfo.triggerAutomaticRecheck(authID)
}

func (e *ChatGPTWebExecutor) triggerImageQuotaEvidenceAccountInfoRefresh(authID string) bool {
	return e.TriggerImageQuotaEvidenceAccountInfoRefresh(authID, "")
}

// TriggerImageQuotaEvidenceAccountInfoRefresh schedules an authoritative quota recheck scoped to the supplied instance when present.
func (e *ChatGPTWebExecutor) TriggerImageQuotaEvidenceAccountInfoRefresh(authID, authInstanceID string) bool {
	return e != nil && e.accountInfo != nil &&
		e.accountInfo.triggerImageQuotaEvidenceRecheckForInstance(authID, authInstanceID)
}

func (e *ChatGPTWebExecutor) triggerAmbiguousImageAccountInfoRefresh(authID string) bool {
	return e != nil && e.accountInfo != nil && e.accountInfo.triggerAmbiguousImageRecheck(authID)
}

// SyncAccountInfoRecovery reconciles one persisted image quota reset schedule.
func (e *ChatGPTWebExecutor) SyncAccountInfoRecovery(auth *cliproxyauth.Auth) {
	if e == nil || e.accountInfo == nil {
		return
	}
	e.accountInfo.syncPersistedRecovery(auth)
}
