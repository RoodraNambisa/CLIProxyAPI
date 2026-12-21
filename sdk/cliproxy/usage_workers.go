package cliproxy

import (
	"context"
	"sync"
	"time"

	internalusage "github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
)

// Restore and periodic writes have distinct lifetimes. A checkpoint always
// reads the source and its ownership decision from one restore attempt.
type usageRestoreState struct {
	mu              sync.Mutex
	cancel          context.CancelFunc
	done            chan struct{}
	active, applied bool
	source          internalusage.StatisticsStorageSnapshot
	// A failed restore must not replace an unapplied main snapshot.
	needsSidecar           bool
	startedAt, completedAt time.Time
	added, skipped         int64
	errorCode              string
}

type usageCheckpoint struct {
	active, applied, needsSidecar bool
	source                        internalusage.StatisticsStorageSnapshot
}

func (r *usageRestoreState) checkpoint() usageCheckpoint {
	r.mu.Lock()
	defer r.mu.Unlock()
	return usageCheckpoint{active: r.active, applied: r.applied, needsSidecar: r.needsSidecar, source: r.source}
}

func (r *usageRestoreState) begin() (context.Context, chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active || r.applied {
		return nil, nil
	}
	// Completion publishes the outcome before the loader releases its
	// removal tracker. Wait for that cleanup before admitting a retry.
	if r.done != nil {
		select {
		case <-r.done:
		default:
			return nil, nil
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.cancel = cancel
	r.done = done
	r.active = true
	r.applied = false
	r.startedAt = time.Now().UTC()
	r.completedAt = time.Time{}
	r.added = 0
	r.skipped = 0
	r.errorCode = ""

	return ctx, done
}

func (r *usageRestoreState) complete(done chan struct{}, applied bool, source internalusage.StatisticsStorageSnapshot, result internalusage.MergeResult, errorCode string) {
	r.mu.Lock()
	var cancel context.CancelFunc
	if r.done == done {
		r.active = false
		r.applied = applied
		r.source = source
		r.needsSidecar = !applied
		cancel = r.cancel
		r.cancel = nil
		r.completedAt = time.Now().UTC()
		r.added = result.Added
		r.skipped = result.Skipped
		r.errorCode = errorCode
	}
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (r *usageRestoreState) snapshot(enabled bool) internalusage.RestoreRuntimeSnapshot {
	r.mu.Lock()
	snapshot := internalusage.RestoreRuntimeSnapshot{
		Source:        r.source,
		Enabled:       enabled,
		Active:        r.active,
		Applied:       r.applied,
		NeedsSidecar:  r.needsSidecar,
		Added:         r.added,
		Skipped:       r.skipped,
		SafeErrorCode: r.errorCode,
	}
	if !r.startedAt.IsZero() {
		startedAt := r.startedAt
		snapshot.StartedAt = &startedAt
	}
	if !r.completedAt.IsZero() {
		completedAt := r.completedAt
		snapshot.CompletedAt = &completedAt
	}
	r.mu.Unlock()
	switch {
	case !enabled:
		snapshot.Status = "disabled"
	case snapshot.Active:
		snapshot.Status = "running"
	case snapshot.SafeErrorCode != "":
		snapshot.Status = "failed"
	case snapshot.Applied:
		snapshot.Status = "completed"
	default:
		snapshot.Status = "idle"
	}
	return snapshot
}

// stop cancels and joins the background loader. It reports whether
// live history must be preserved in the pending sidecar instead of replacing
// an unapplied main snapshot.
func (r *usageRestoreState) stop() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	cancel := r.cancel
	done := r.done
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	r.mu.Lock()
	needsSidecar := r.needsSidecar
	if done == r.done {
		r.done = nil
		r.cancel = nil
		r.active = false
	}
	r.mu.Unlock()
	return needsSidecar
}

type usageWriterLoop struct {
	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

func (w *usageWriterLoop) begin() (context.Context, chan struct{}) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cancel != nil {
		return nil, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	w.cancel = cancel
	w.done = done

	return ctx, done
}

func (w *usageWriterLoop) stop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	cancel := w.cancel
	done := w.done
	w.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	w.mu.Lock()
	if w.done == done {
		w.cancel = nil
		w.done = nil
	}
	w.mu.Unlock()
}
