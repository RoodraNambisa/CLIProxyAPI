package auth

import (
	"maps"
	"reflect"
	"strings"
	"sync/atomic"
)

// Executor bindings change independently from credential publication. Only
// lifecycle.mu mutates the directory. A registration burst clones at most
// once between reads. Readers may safely iterate a previously published set.
type executorSet map[string]ProviderExecutor

type executorDirectory struct {
	life        executorLifecycle
	bindings    executorSet
	published   atomic.Pointer[executorSet]
	fallbacks   map[string]bool
	maintenance map[string]maintenanceCalls
}

func (d *executorDirectory) snapshot() executorSet { return *d.version() }

func (set executorSet) has(provider string) bool {
	return set[provider] != nil || set[providerName(provider)] != nil
}

func (d *executorDirectory) version() *executorSet {
	if active := d.published.Load(); active != nil {
		return active
	}
	d.life.mu.Lock()
	defer d.life.mu.Unlock()
	if active := d.published.Load(); active != nil {
		return active
	}
	snapshot := d.bindings
	d.published.Store(&snapshot)
	return &snapshot
}

func (d *executorDirectory) writableLocked() executorSet {
	if d.published.Swap(nil) != nil {
		d.bindings = maps.Clone(d.bindings)
	}
	if d.bindings == nil {
		d.bindings = make(executorSet)
	}
	return d.bindings
}

func providerName(id string) string { return strings.ToLower(strings.TrimSpace(id)) }

// Inspect the registration and its origin in the same generation.
func (d *executorDirectory) hasExplicit(provider string) bool {
	key := providerName(provider)
	d.life.mu.Lock()
	defer d.life.mu.Unlock()
	return d.life.phase == executorsRunning && d.bindings[key] != nil && !d.fallbacks[key]
}

func (d *executorDirectory) lookup(provider string) ProviderExecutor {
	entries := d.snapshot()
	if exec := entries[provider]; exec != nil {
		return exec
	}
	return entries[providerName(provider)]
}

type executorRegistration uint8

const (
	executorReplace executorRegistration = iota
	executorIfTypeChanged
	executorFallback
)

// Only the caller runs provider code and scheduler work, outside the lock.
type executorChange struct {
	previous ProviderExecutor
	accepted bool
	retire   *executorRetirement
}

func (d *executorDirectory) register(provider string, next ProviderExecutor, policy executorRegistration) executorChange {
	life := &d.life
	life.mu.Lock()
	defer life.mu.Unlock()
	if life.ownedLocked(next) {
		return executorChange{}
	}
	if life.phase != executorsRunning {
		if policy != executorReplace {
			return executorChange{}
		}
		return executorChange{retire: life.reserveCloseLocked(next)}
	}
	previous := d.bindings[provider]
	if (policy == executorIfTypeChanged && reflect.TypeOf(previous) == reflect.TypeOf(next)) ||
		(policy == executorFallback && previous != nil && !d.fallbacks[provider]) {
		return executorChange{}
	}
	if policy == executorFallback {
		if d.fallbacks == nil {
			d.fallbacks = make(map[string]bool)
		}
		d.fallbacks[provider] = true
	} else {
		delete(d.fallbacks, provider)
	}
	change := executorChange{previous: previous, accepted: true}
	if sameProviderExecutor(previous, next) {
		return change
	}
	d.writableLocked()[provider] = next
	if previous != nil {
		change.retire = d.retireLocked(provider, previous)
	}
	return change
}

func (d *executorDirectory) unregister(provider string) executorChange {
	d.life.mu.Lock()
	defer d.life.mu.Unlock()
	previous := d.bindings[provider]
	if previous == nil {
		return executorChange{}
	}
	delete(d.writableLocked(), provider)
	delete(d.fallbacks, provider)
	change := executorChange{previous: previous, accepted: true}
	if d.life.phase == executorsRunning {
		change.retire = d.retireLocked(provider, previous)
	}
	return change
}

// The first caller takes responsibility for draining. Preserve SDK lookup
// after closure until an explicit unregister, without closing any owner twice.
func (d *executorDirectory) seal() (<-chan struct{}, []ProviderExecutor, bool) {
	life := &d.life
	life.mu.Lock()
	defer life.mu.Unlock()
	if life.phase != executorsRunning {
		return life.done, nil, false
	}
	life.phase = executorsClosing
	d.fallbacks = nil
	life.done = make(chan struct{})
	executors := make([]ProviderExecutor, 0, len(d.bindings))
	for _, executor := range d.bindings {
		if !life.ownedLocked(executor) {
			executors = append(executors, executor)
			life.shutdown = append(life.shutdown, executor)
		}
	}
	return life.done, executors, true
}
