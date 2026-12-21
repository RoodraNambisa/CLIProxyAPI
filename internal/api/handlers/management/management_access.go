package management

import (
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxFailures = 5
	banDuration = 30 * time.Minute
)

// The immutable environment settings, local override and IP counters are
// independent of configuration editing and long-running credential operations.
type managementAccess struct {
	localMu             sync.RWMutex
	localPassword       string
	allowRemoteOverride bool
	envSecret           string
	proof               atomic.Pointer[managementKeyProof]
	attemptsMu          sync.Mutex
	failed              map[string]*attemptInfo
}

func (a *managementAccess) setLocal(password string) {
	a.localMu.Lock()
	defer a.localMu.Unlock()
	a.localPassword = password
}

func (a *managementAccess) local() string {
	a.localMu.RLock()
	defer a.localMu.RUnlock()
	return a.localPassword
}

type attemptInfo struct {
	count        int
	blockedUntil time.Time
	lastActivity time.Time // track last activity for cleanup
}

func (a *managementAccess) blockedFor(ip string, now time.Time) time.Duration {
	a.attemptsMu.Lock()
	defer a.attemptsMu.Unlock()
	entry := a.failed[ip]
	if entry == nil || entry.blockedUntil.IsZero() {
		return 0
	}
	if left := entry.blockedUntil.Sub(now); left > 0 {
		return left
	}
	entry.blockedUntil = time.Time{}
	entry.count = 0
	return 0
}

func (a *managementAccess) failure(ip string, now time.Time) {
	a.attemptsMu.Lock()
	defer a.attemptsMu.Unlock()
	if a.failed == nil {
		a.failed = make(map[string]*attemptInfo)
	}
	entry := a.failed[ip]
	if entry == nil {
		entry = &attemptInfo{}
		a.failed[ip] = entry
	}
	entry.count++
	entry.lastActivity = now
	if entry.count >= maxFailures {
		entry.blockedUntil = now.Add(banDuration)
		entry.count = 0
	}
}

func (a *managementAccess) success(ip string) {
	a.attemptsMu.Lock()
	defer a.attemptsMu.Unlock()
	if entry := a.failed[ip]; entry != nil {
		entry.count = 0
		entry.blockedUntil = time.Time{}
	}
}

// purgeStaleAttempts removes IP entries that have been idle beyond attemptMaxIdleTime
// and whose ban (if any) has expired.
func (a *managementAccess) purgeStaleAttempts(now time.Time) {
	a.attemptsMu.Lock()
	defer a.attemptsMu.Unlock()
	for ip, ai := range a.failed {
		// Skip if still banned
		if !ai.blockedUntil.IsZero() && now.Before(ai.blockedUntil) {
			continue
		}
		// Remove if idle too long
		if now.Sub(ai.lastActivity) > attemptMaxIdleTime {
			delete(a.failed, ip)
		}
	}
}
