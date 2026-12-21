// Package antigravitycredits owns credit availability and temporary model
// preferences for one credential instance. It has no transport dependencies.
package antigravitycredits

import (
	"context"
	"sync"
	"time"
)

const RefreshInterval = 10 * time.Minute

type Hint struct {
	Known                  bool
	Available              bool
	CreditAmount           float64
	MinCreditAmount        float64
	PaidTierID             string
	CredentialKey          string
	UnavailableUntil       time.Time
	PermanentlyUnavailable bool
	UpdatedAt              time.Time
}

// IsFresh reports whether the hint can still be used for routing decisions.
func (h Hint) IsFresh(now time.Time) bool {
	return h.Known && !h.UpdatedAt.IsZero() && now.Sub(h.UpdatedAt) < RefreshInterval
}

// BlocksRouting reports whether a negative hint is still authoritative for routing.
func (h Hint) BlocksRouting(now time.Time) bool {
	return h.Known && !h.Available && (h.PermanentlyUnavailable || h.UnavailableUntil.After(now))
}

type Failure struct {
	Count                    int
	DisabledUntil            time.Time
	PermanentlyDisabled      bool
	ExplicitBalanceExhausted bool
}

// Account serializes balance observations, retry state and model deadlines.
type Account struct {
	nextSweep   time.Time
	mu          sync.Mutex
	key         string
	closed      bool
	hint        Hint
	failed      Failure
	lastAttempt time.Time
	refresh     *Refresh
	deadlines   map[string]modelDeadline
}

// Hint is a copy. The caller must match the credential key before use.
func (a *Account) Hint() (Hint, bool) {
	if a == nil {
		return Hint{}, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.hint, !a.closed && !a.hint.UpdatedAt.IsZero()
}

func (a *Account) accepts(key string) bool {
	return !a.closed && key != "" && (a.key == "" || a.key == key)
}

func (a *Account) Failure(key string, now time.Time) Failure {
	if a == nil {
		return Failure{}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.accepts(key) {
		return Failure{}
	}
	if !a.failed.DisabledUntil.IsZero() && !a.failed.DisabledUntil.After(now) {
		a.failed = Failure{}
	}
	return a.failed
}

func (a *Account) Disable(key string, now, until time.Time) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.accepts(key) || a.failed.PermanentlyDisabled {
		return
	}
	a.invalidate()
	a.key = key
	a.hint = Hint{Known: true, CredentialKey: key, UnavailableUntil: until, UpdatedAt: now}
	if until.IsZero() {
		a.failed = Failure{PermanentlyDisabled: true, ExplicitBalanceExhausted: true}
		a.hint.PermanentlyUnavailable = true
		a.hint.MinCreditAmount = 1
		return
	}
	a.failed.Count++
	a.failed.DisabledUntil = until
}

func (a *Account) MarkAvailable(key string, now time.Time) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.accepts(key) || a.failed.PermanentlyDisabled || a.hint.PermanentlyUnavailable {
		return
	}
	a.invalidate()
	a.key = key
	a.failed = Failure{}
	a.hint.Known = true
	a.hint.Available = true
	a.hint.CredentialKey = key
	a.hint.UnavailableUntil = time.Time{}
	a.hint.UpdatedAt = now
}

// Close is idempotent and severs the in-flight refresh. No late callback
// can write into the next installation of a credential bearing the same ID.
func (a *Account) Close() {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = true
	a.invalidate()
	a.deadlines = nil
	a.hint = Hint{}
	a.failed = Failure{}
}

// Refresh is both the cancellation owner and a unique completion token.
type Refresh struct {
	account *Account
	cancel  context.CancelFunc
}

func (a *Account) invalidate() {
	if a.refresh != nil {
		a.refresh.cancel()
		a.refresh = nil
	}
}

func (a *Account) Refreshing() bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.refresh != nil
}

// BeginRefresh checks both the last attempt and negative balance validity.
// A change of token invalidates any pending work for the old token.
func (a *Account) BeginRefresh(ctx context.Context, key string, now time.Time) (context.Context, *Refresh) {
	if a == nil || key == "" || ctx.Err() != nil {
		return ctx, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ctx, nil
	}
	if a.key != key {
		a.invalidate()
		a.key = key
		a.lastAttempt = time.Time{}
		a.failed = Failure{}
		a.hint = Hint{}
		a.deadlines = nil
	}
	if a.refresh != nil || a.hint.IsFresh(now) || a.hint.BlocksRouting(now) || (!a.lastAttempt.IsZero() && now.Sub(a.lastAttempt) < RefreshInterval) {
		return ctx, nil
	}
	child, cancel := context.WithCancel(ctx)
	a.refresh = &Refresh{account: a, cancel: cancel}
	a.lastAttempt = now
	return child, a.refresh
}

func (r *Refresh) Finish(hint Hint, valid bool) {
	if r == nil {
		return
	}
	defer r.cancel()
	a := r.account
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.refresh != r {
		return
	}
	a.refresh = nil
	if !valid {
		return
	}
	hint.CredentialKey = a.key
	if hint.UpdatedAt.IsZero() {
		hint.UpdatedAt = time.Now()
	}
	a.hint = hint
	if hint.Available {
		a.failed = Failure{}
	}
}
