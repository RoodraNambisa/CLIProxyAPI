package auth

import (
	"errors"
	"sync"

	log "github.com/sirupsen/logrus"
)

type executorPhase uint8

const (
	executorsRunning executorPhase = iota
	executorsClosing
	executorsDraining
	executorsStopped
)

// Registry mutations use only mu. Never acquire the credential lock, invoke
// provider callbacks or wait for other work while holding this lock.
// Refresh admission ends when shutdown starts. Replacements that began before
// persistence drains must finish first. Late closes join until finalization.
type executorLifecycle struct {
	mu                sync.Mutex
	idle              *sync.Cond
	phase             executorPhase
	refreshes         sync.WaitGroup
	retiring          map[*executorRetirement]struct{}
	shutdown          []ProviderExecutor
	beforeDrain       int
	done              chan struct{}
	err               error
	beforeRefreshWait func()
}

func (life *executorLifecycle) running() bool {
	life.mu.Lock()
	defer life.mu.Unlock()
	return life.phase == executorsRunning
}

func (life *executorLifecycle) beginRefresh() (func(), error) {
	life.mu.Lock()
	defer life.mu.Unlock()
	if life.phase != executorsRunning {
		return nil, errors.New("auth manager executors are closed")
	}
	life.refreshes.Add(1)
	return life.refreshes.Done, nil
}

func (life *executorLifecycle) waitRefreshes() {
	if life.beforeRefreshWait != nil {
		life.beforeRefreshWait()
	}
	life.refreshes.Wait()
}

func (life *executorLifecycle) ownedLocked(executor ProviderExecutor) bool {
	for job := range life.retiring {
		if sameProviderExecutor(job.executor, executor) {
			return true
		}
	}
	for _, candidate := range life.shutdown {
		if sameProviderExecutor(candidate, executor) {
			return true
		}
	}
	return false
}

// Track jobs by identity even when a provider implements the interface
// with a value that cannot be used as a map key.
type executorRetirement struct {
	life        *executorLifecycle
	executor    ProviderExecutor
	beforeDrain bool
	maintenance maintenanceCalls
}

func (life *executorLifecycle) reserveCloseLocked(executor ProviderExecutor) *executorRetirement {
	if life.retiring == nil {
		life.retiring = make(map[*executorRetirement]struct{})
	}
	job := &executorRetirement{life: life, executor: executor, beforeDrain: life.phase < executorsDraining}
	life.retiring[job] = struct{}{}
	if job.beforeDrain {
		life.beforeDrain++
	}
	return job
}

func (job *executorRetirement) run(reason, provider string) {
	if len(job.maintenance) > 0 {
		// A maintenance callback may itself trigger registration. Do not
		// wait for that callback on its own stack. Lifecycle shutdown joins
		// the existing retirement job before returning.
		job.maintenance.stop()
		go func() {
			job.maintenance.wait()
			job.close(reason, provider)
		}()
		return
	}
	job.close(reason, provider)
}

func (job *executorRetirement) close(reason, provider string) {
	var errClose error
	defer func() { job.finish(errClose) }()
	errClose = closeProviderExecutor(job.executor)
	if errClose != nil {
		log.Errorf("failed to close provider executor %s (%s): %v", provider, reason, errClose)
	}
}

func (job *executorRetirement) finish(errClose error) {
	life := job.life
	life.mu.Lock()
	defer life.mu.Unlock()
	delete(life.retiring, job)
	if job.beforeDrain {
		life.beforeDrain--
	}
	if life.phase != executorsRunning {
		life.shutdown = append(life.shutdown, job.executor)
		if life.phase != executorsStopped && errClose != nil {
			life.err = errors.Join(life.err, errClose)
		}
	}
	if life.idle != nil {
		life.idle.Broadcast()
	}
}

func (life *executorLifecycle) waitRetirements() {
	life.mu.Lock()
	defer life.mu.Unlock()
	life.phase = executorsDraining
	life.idle = sync.NewCond(&life.mu)
	for life.beforeDrain != 0 {
		life.idle.Wait()
	}
}

func (life *executorLifecycle) finish(err error) {
	life.mu.Lock()
	defer life.mu.Unlock()
	for len(life.retiring) != 0 {
		life.idle.Wait()
	}
	life.phase = executorsStopped
	life.err = errors.Join(err, life.err)
	close(life.done)
}
