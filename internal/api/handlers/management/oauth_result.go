package management

import (
	"crypto/sha256"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/cache"
)

// A completed login releases its active session. Strict status reads still
// need to distinguish that event from an unknown state after a restart.
// The cache belongs to this session store, under its lock. Do not retain the
// provider, credential, callback data or raw state.
const maxLoginReceipts = 256

type loginReceipt struct {
	until   time.Time
	retired <-chan struct{}
}

type loginReceipts struct {
	saved *cache.BoundedLRU[[sha256.Size]byte, loginReceipt]
}

func (r *loginReceipts) forget(state string) {
	if r.saved != nil {
		r.saved.Delete(sha256.Sum256([]byte(state)))
	}
}

func (r *loginReceipts) record(state string, receipt loginReceipt) {
	if r.saved == nil {
		r.saved = cache.NewBoundedLRU[[sha256.Size]byte, loginReceipt](maxLoginReceipts, nil)
	}
	r.saved.GetOrAdd(sha256.Sum256([]byte(state)), func() loginReceipt { return receipt })
}

func (r *loginReceipts) has(state string, now time.Time) bool {
	if r.saved == nil {
		return false
	}
	key := sha256.Sum256([]byte(state))
	receipt, ok := r.saved.Peek(key)
	if !ok {
		return false
	}
	select {
	case <-receipt.retired:
	default:
		if now.Before(receipt.until) {
			return true
		}
	}
	r.saved.Delete(key)
	return false
}
