package antigravitycredits

import (
	"strings"
	"time"
)

type modelDeadline struct {
	cooldown    time.Time
	preferUntil time.Time
}

func (a *Account) modelLocked(model string, now time.Time) modelDeadline {
	value := a.deadlines[model]
	if !value.cooldown.After(now) {
		value.cooldown = time.Time{}
	}
	if !value.preferUntil.After(now) {
		value.preferUntil = time.Time{}
	}
	if value == (modelDeadline{}) {
		delete(a.deadlines, model)
	}
	return value
}

// Deadlines returns remaining cooldown and whether to prefer credits.
func (a *Account) Deadlines(model string, now time.Time) (time.Duration, bool) {
	if a == nil {
		return 0, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	value := a.modelLocked(strings.TrimSpace(model), now)
	return max(0, value.cooldown.Sub(now)), !value.preferUntil.IsZero()
}

func (a *Account) CoolDown(model string, now, until time.Time) {
	a.updateDeadline(model, now, func(v *modelDeadline) { v.cooldown = until })
}

func (a *Account) Prefer(model string, now, until time.Time) {
	a.updateDeadline(model, now, func(v *modelDeadline) { v.preferUntil = until })
}

func (a *Account) updateDeadline(model string, now time.Time, change func(*modelDeadline)) {
	model = strings.TrimSpace(model)
	if a == nil || model == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	if a.deadlines == nil {
		a.deadlines = make(map[string]modelDeadline)
	}
	value := a.modelLocked(model, now)
	change(&value)
	if value == (modelDeadline{}) {
		delete(a.deadlines, model)
		return
	}
	// Prune expired model aliases at most once per minute, even if
	// this credential has hundreds of active models.
	if len(a.deadlines) >= 128 && !now.Before(a.nextSweep) {
		a.nextSweep = now.Add(time.Minute)
		for name := range a.deadlines {
			a.modelLocked(name, now)
		}
	}
	a.deadlines[model] = value
}
