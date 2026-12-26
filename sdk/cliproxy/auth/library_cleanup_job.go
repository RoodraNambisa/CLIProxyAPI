package auth

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

type libraryCleanupJob struct {
	mu             sync.Mutex
	task           LibraryCleanupTask
	ctx            context.Context
	cancel         context.CancelFunc
	stopStore      func() bool
	retired, store <-chan struct{}
	done           chan struct{}
}

func newLibraryCleanupJob(binding, store context.Context, targets []LibraryCleanupTarget, concurrency int, source string) *libraryCleanupJob {
	ctx, cancel := context.WithCancel(binding)
	j := &libraryCleanupJob{
		ctx: ctx, cancel: cancel, stopStore: context.AfterFunc(store, cancel), retired: binding.Done(), store: store.Done(), done: make(chan struct{}),
		task: LibraryCleanupTask{ID: uuid.NewString(), State: "running", Source: source, Concurrency: concurrency,
			StartedAt: time.Now(), Results: make([]LibraryCleanupResult, len(targets)), TotalCredentials: len(targets)},
	}
	for i, target := range targets {
		j.task.Results[i] = LibraryCleanupResult{Name: target.Name, LibraryCleanupProgress: chatgptwebauth.LibraryCleanupProgress{Stage: "queued"}}
	}
	return j
}

func (j *libraryCleanupJob) expired() bool {
	select {
	case <-j.retired:
		return true
	case <-j.store:
		return true
	default:
		return false
	}
}

func (j *libraryCleanupJob) finished() bool {
	select {
	case <-j.done:
		return true
	default:
		return false
	}
}

// A page of zero requests the full SDK snapshot. Progress counters are
// maintained at update time, so HTTP polling only visits the requested page.
func (j *libraryCleanupJob) snapshot(page int) *LibraryCleanupTask {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.expired() {
		return nil
	}
	out := j.task
	if out.FinishedAt != nil {
		stamp := *out.FinishedAt
		out.FinishedAt = &stamp
	}
	items := out.Results
	if page > 0 {
		const limit = 25
		out.Page = max(1, min(page, (len(items)+limit-1)/limit))
		start := (out.Page - 1) * limit
		items = items[start:min(start+limit, len(items))]
	}
	out.Results = append([]LibraryCleanupResult(nil), items...)
	for i := range out.Results {
		out.Results[i].LibraryCleanupProgress = out.Results[i].LibraryCleanupProgress.Clone()
	}
	return &out
}

func (j *libraryCleanupJob) stop() {
	j.mu.Lock()
	if j.task.State == "running" {
		j.task.State = "canceling"
	}
	cancel := j.cancel
	j.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (j *libraryCleanupJob) finish() {
	j.stopStore()
	j.mu.Lock()
	state := "completed"
	for i := range j.task.Results {
		result := &j.task.Results[i]
		switch result.Stage {
		case "queued":
			result.Stage = "canceled"
			j.task.ProcessedCredentials++
		case "failed", "canceled":
			state = "completed_with_errors"
		}
	}
	if j.ctx.Err() != nil || j.expired() || j.task.State == "canceling" {
		state = "canceled"
	}
	j.task.State = state
	finished := time.Now()
	j.task.FinishedAt = &finished
	cancel := j.cancel
	j.ctx, j.cancel, j.stopStore = nil, nil, nil
	j.mu.Unlock()
	cancel()
	close(j.done)
}

// Each worker owns one row. Terminal rows and other jobs cannot be
// overwritten by provider callbacks that arrive after the operation.
func (j *libraryCleanupJob) update(i int, result LibraryCleanupResult, final bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	row := &j.task.Results[i]
	switch row.Stage {
	case "completed", "failed", "canceled":
		return
	}
	if final {
		j.task.ProcessedCredentials++
	} else {
		switch result.Stage {
		case "completed", "failed", "canceled":
			return
		}
	}
	j.task.DeletedFiles += result.Deleted - row.Deleted
	result.Name = row.Name
	result.LibraryCleanupProgress = result.LibraryCleanupProgress.Clone()
	*row = result
}

type maintenanceRunner func(context.Context, maintenanceSelection, maintenanceAction) error

func (j *libraryCleanupJob) run(targets []LibraryCleanupTarget, concurrency int, reserve maintenanceRunner) {
	defer j.finish()
	jobs := make(chan int)
	var workers sync.WaitGroup
	for range min(concurrency, len(targets)) {
		workers.Go(func() {
			for index := range jobs {
				if j.ctx.Err() != nil || j.expired() {
					return
				}
				j.process(index, targets[index], reserve)
			}
		})
	}
	defer workers.Wait()
	defer close(jobs)
	for i := range targets {
		select {
		case <-j.ctx.Done():
			return
		case jobs <- i:
		}
	}
}

func (j *libraryCleanupJob) process(index int, target LibraryCleanupTarget, reserve maintenanceRunner) {
	report := func(p chatgptwebauth.LibraryCleanupProgress) {
		j.update(index, LibraryCleanupResult{LibraryCleanupProgress: p}, false)
	}
	report(chatgptwebauth.LibraryCleanupProgress{Stage: "waiting"})
	selection := maintenanceSelection{id: target.AuthID, instance: target.InstanceID, store: j.store}
	progress := chatgptwebauth.LibraryCleanupProgress{Stage: "waiting"}
	err := reserve(j.ctx, selection, func(ctx context.Context, auth *Auth, executor ProviderExecutor) error {
		var failure error
		progress, failure = target.cleanup(ctx, auth, executor, report)
		return failure
	})
	result := LibraryCleanupResult{LibraryCleanupProgress: progress}
	result.Stage = "completed"
	if err != nil {
		result.FailureStage = progress.Stage
		result.Stage = "failed"
		result.ErrorCode, result.HTTPStatus = LibraryCleanupError(err)
		if errors.Is(err, context.Canceled) || j.ctx.Err() != nil {
			result.Stage = "canceled"
		}
	}
	j.update(index, result, true)
}

func (target LibraryCleanupTarget) cleanup(ctx context.Context, auth *Auth, executor ProviderExecutor, report func(chatgptwebauth.LibraryCleanupProgress)) (chatgptwebauth.LibraryCleanupProgress, error) {
	progress := chatgptwebauth.LibraryCleanupProgress{Stage: "waiting"}
	if !strings.EqualFold(auth.Provider, chatgptwebauth.Provider) {
		return progress, errors.New("credential changed before cleanup")
	}
	if target.requiredBytes != nil {
		automatic, ok := executor.(AutomaticLibraryCleanupExecutor)
		if !ok {
			return progress, errors.New("automatic library cleanup is not supported")
		}
		return automatic.CleanupLibraryWhenFull(ctx, auth, *target.requiredBytes, report)
	}
	cleaner, ok := executor.(LibraryCleanupExecutor)
	if !ok {
		return progress, errors.New("library cleanup is not supported")
	}
	return cleaner.CleanupLibrary(ctx, auth, report)
}
