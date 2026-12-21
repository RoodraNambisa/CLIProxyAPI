package cliproxy

import (
	"context"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/authfileguard"
)

// maintenanceQueue serializes candidate admission, quarantine ownership and
// retries. Filesystem operations must run outside mu.
type maintenanceQueue struct {
	// mu protects auth maintenance queue state.
	mu sync.Mutex

	// cancel stops the optional auth maintenance worker.
	cancel context.CancelFunc

	// done is closed when the maintenance worker exits.
	done chan struct{}

	// queue stores pending auth file deletions.
	queue []authMaintenanceCandidate

	// pending deduplicates queued auth files by canonical path.
	pending map[string]struct{}

	// Only active attempts need cancellation state. A replacement is
	// distinguished from an earlier attempt even after the old key is gone.
	inFlight    map[string]maintenanceAttempt
	nextAttempt uint64

	// staged tracks paths whose watcher events belong to maintenance deletion.
	staged map[string]int

	// deleteGenerations retains durable deletion identities across safe retries.
	deleteGenerations map[string]*authfileguard.DeleteGeneration

	// deleteClearing prevents a replacement delete generation from
	// starting while a canceled queued generation clears its durable quarantine.
	deleteClearing map[string]*authfileguard.DeleteGeneration

	// wake nudges the maintenance worker to wake early.
	wake chan struct{}

	// dirtyQueue stores changed auth IDs that need an indexed policy check.
	dirtyQueue []string

	// dirtySet deduplicates changed auth IDs waiting for policy checks.
	dirtySet map[string]struct{}

	// rescanNeeded preserves work rejected by bounded queues.
	rescanNeeded bool
	backpressure uint64

	// dependencyReconcilePending retries retained Codex cleanup after a transient failure.
	dependencyReconcilePending bool
}
