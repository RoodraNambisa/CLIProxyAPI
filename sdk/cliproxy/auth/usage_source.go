package auth

import (
	"context"
	"hash/maphash"
	"strings"
	"sync"
	"weak"
)

// Only exact values are protected across credentials. Use process-local
// fingerprints so neither the catalog nor a query retains the original text.
var usageSourceSeed = maphash.MakeSeed()

func usageSourceID(value string) uint64 {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	return max(1, maphash.String(usageSourceSeed, value))
}

const (
	usageAttributeKey = iota
	usageMetadataKey
	usageStorageKey
	usageHiddenAccount
	usageHiddenEmail
	usageSourceSlots
)

// Fixed size keeps the catalog comparable without allocating per credential.
// Only suppressed account fields belong here, never ordinary display names.
type usageSourceIDs [usageSourceSlots]uint64

// UsageSourceCache protects a historical source even when its original
// credential is gone. The catalog is read at most once per revision.
type UsageSourceCache struct {
	mu       sync.Mutex
	manager  weak.Pointer[Manager]
	revision uint64
	match    func(string) bool
}

// Matcher returns an immutable, lock-free predicate for a statistics scan.
// A nil predicate means there are no protected source values.
func (c *UsageSourceCache) Matcher(ctx context.Context, m *Manager) (func(string) bool, error) {
	if m == nil {
		return nil, ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	view := m.readCredentials()
	view.guard.RLock()
	defer view.guard.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.manager.Value() == m && c.revision == view.directory.indexes.revision {
		return c.match, nil
	}

	var protected map[uint64]struct{}
	for _, info := range view.directory.indexes.usage {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, id := range info.protected {
			if id == 0 {
				continue
			}
			if protected == nil {
				protected = make(map[uint64]struct{})
			}
			protected[id] = struct{}{}
		}
	}
	c.manager, c.revision, c.match = weak.Make(m), view.directory.indexes.revision, nil
	if len(protected) != 0 {
		c.match = func(value string) bool {
			_, found := protected[usageSourceID(value)]
			return found
		}
	}
	return c.match, nil
}
