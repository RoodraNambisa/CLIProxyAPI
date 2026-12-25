package management

import (
	"context"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/pathlock"
)

// Handlers can operate on the same directory through different paths. Lock
// the whole operation, including rollback. This set is deliberately separate
// from the lower-level locks acquired inside a single file transaction.
var managedAuthOperationLocks pathlock.Set

func lockManagedAuthFileOperationContext(ctx context.Context, path string) (func(), error) {
	return managedAuthOperationLocks.LockContext(ctx, path)
}
