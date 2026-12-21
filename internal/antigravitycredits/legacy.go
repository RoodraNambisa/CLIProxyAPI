package antigravitycredits

import (
	"strings"
	"sync"
	"time"
)

// Legacy keeps the ID-only SDK helpers usable for standalone credentials.
// Runtime credential instances never share this table as their state.
type Legacy struct {
	mu       sync.Mutex
	accounts map[string]*Account
}

var Standalone Legacy

func (l *Legacy) Lookup(id string) *Account {
	id = strings.TrimSpace(id)
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.accounts[id]
}

func (l *Legacy) ForID(id string) *Account {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.accounts == nil {
		l.accounts = make(map[string]*Account)
	}
	if l.accounts[id] == nil {
		l.accounts[id] = &Account{}
	}
	return l.accounts[id]
}

func (l *Legacy) Reset() {
	l.mu.Lock()
	previous := l.accounts
	l.accounts = nil
	l.mu.Unlock()
	for _, a := range previous {
		a.Close()
	}
}

// Store preserves explicit hints supplied through the old SDK entry point.
func (l *Legacy) Store(id string, hint Hint) {
	a := l.ForID(id)
	if a == nil {
		return
	}
	if hint.UpdatedAt.IsZero() {
		hint.UpdatedAt = time.Now()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	a.invalidate()
	if hint.CredentialKey != a.key {
		a.failed = Failure{}
		a.deadlines = nil
		a.lastAttempt = time.Time{}
		a.key = hint.CredentialKey
	}
	a.hint = hint
}
