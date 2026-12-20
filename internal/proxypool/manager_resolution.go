package proxypool

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

// Resolve implements coreauth.ProxyResolver.
func (m *Manager) Resolve(ctx context.Context, auth *coreauth.Auth) (coreauth.ResolvedProxy, error) {
	return m.resolve(ctx, auth, false)
}

// ResolveForProbe selects the current route for an API credential draft without
// creating, replacing or remembering a persistent credential binding.
func (m *Manager) ResolveForProbe(ctx context.Context, auth *coreauth.Auth) (coreauth.ResolvedProxy, error) {
	return m.resolve(ctx, auth, true)
}

func (m *Manager) resolve(ctx context.Context, auth *coreauth.Auth, probe bool) (coreauth.ResolvedProxy, error) {
	if auth == nil {
		return coreauth.ResolvedProxy{}, nil
	}
	if strings.EqualFold(strings.TrimSpace(auth.Provider), "aistudio") {
		return m.resolveAIStudioRelayProxy(ctx, auth, probe)
	}
	if explicit := strings.TrimSpace(auth.ProxyURL); explicit != "" {
		if _, errParse := proxyutil.Parse(explicit); errParse != nil {
			return coreauth.ResolvedProxy{}, &UnavailableError{Cause: errParse}
		}
		return coreauth.ResolvedProxy{URL: explicit, Source: "auth"}, nil
	}
	var unlockBinding func()
	if !probe {
		var unlockMemory func()
		var err error
		ctx, auth, unlockMemory, err = m.lockCredentialMemory(ctx, auth)
		if err != nil {
			return coreauth.ResolvedProxy{}, err
		}
		defer unlockMemory()
		lock, err := m.lockBinding(ctx, auth.ID)
		if err != nil {
			return coreauth.ResolvedProxy{}, err
		}
		unlockBinding = sync.OnceFunc(lock)
		defer unlockBinding()
	}
	for {
		if ctx != nil && ctx.Err() != nil {
			return coreauth.ResolvedProxy{}, ctx.Err()
		}
		snapshot := m.snapshot()
		if snapshot == nil {
			return coreauth.ResolvedProxy{}, nil
		}
		targets, matched := internalconfig.MatchProxyRuleTargets(snapshot.rules, auth.Provider, authPriority(auth))
		if !matched {
			if snapshot.globalURL != "" {
				return coreauth.ResolvedProxy{URL: snapshot.globalURL, Source: "global"}, nil
			}
			return coreauth.ResolvedProxy{Source: "inherit"}, nil
		}
		if probe {
			result, err := m.resolveRuleBinding(ctx, snapshot, auth.ID, coreauth.ChatGPTWebCredentialUID(auth), targets, probeBinding)
			if m.snapshot() != snapshot {
				continue
			}
			return result, err
		}
		if errRestore := m.restoreCredentialBinding(snapshot, auth, targets); errRestore != nil {
			if errors.Is(errRestore, errProxyConfigurationChanged) {
				continue
			}
			return coreauth.ResolvedProxy{}, errRestore
		}
		resolved, errResolve := m.resolveRuleBinding(ctx, snapshot, auth.ID, coreauth.ChatGPTWebCredentialUID(auth), targets, reuseBinding)
		if errors.Is(errResolve, errProxyConfigurationChanged) {
			continue
		}
		unlockBinding()
		if errResolve == nil && (resolved.Source == "pool" || resolved.Source == "direct") {
			_, errResolve = m.RememberCredentialBinding(ctx, auth, resolved.BindingID)
		}
		return resolved, errResolve
	}
}

// ResolveExistingBinding resolves an already persisted binding without
// allocating a replacement.
func (m *Manager) ResolveExistingBinding(ctx context.Context, authID string) (coreauth.ResolvedProxy, bool, error) {
	return m.resolveExistingBinding(ctx, authID, "", false)
}

// ResolveExistingBindingForCredential resolves a binding only when it belongs
// to the expected persisted credential generation.
func (m *Manager) ResolveExistingBindingForCredential(ctx context.Context, authID, credentialUID string) (coreauth.ResolvedProxy, bool, error) {
	return m.resolveExistingBinding(ctx, authID, strings.TrimSpace(credentialUID), true)
}

func (m *Manager) resolveExistingBinding(ctx context.Context, authID, credentialUID string, requireCredentialUID bool) (coreauth.ResolvedProxy, bool, error) {
	if m == nil || strings.TrimSpace(authID) == "" {
		return coreauth.ResolvedProxy{}, false, nil
	}
	if requireCredentialUID && credentialUID == "" {
		return coreauth.ResolvedProxy{}, false, nil
	}
	lock, errLock := m.lockBinding(ctx, authID)
	if errLock != nil {
		return coreauth.ResolvedProxy{}, false, errLock
	}
	defer lock()
	for {
		snapshot := m.snapshot()
		if snapshot == nil {
			return coreauth.ResolvedProxy{}, false, nil
		}
		m.mu.RLock()
		binding, exists := m.bindings[authID]
		m.mu.RUnlock()
		if !exists {
			return coreauth.ResolvedProxy{}, false, nil
		}
		if requireCredentialUID && strings.TrimSpace(binding.CredentialUID) != credentialUID {
			return coreauth.ResolvedProxy{}, false, nil
		}
		resolvedURL, valid := m.bindingURL(snapshot, binding)
		if !valid {
			return coreauth.ResolvedProxy{}, false, nil
		}
		usable, errUsable := m.bindingUsable(ctx, snapshot, binding, resolvedURL)
		if errUsable != nil {
			return coreauth.ResolvedProxy{}, true, errUsable
		}
		if m.snapshot() != snapshot {
			continue
		}
		if usable {
			return resolvedProxy(binding, resolvedURL), true, nil
		}
		m.mu.RLock()
		health := m.health[binding.ID]
		m.mu.RUnlock()
		return coreauth.ResolvedProxy{}, true, &UnavailableError{Pool: binding.Pool, RetryTime: health.RetryAfter}
	}
}

func (m *Manager) resolveAIStudioRelayProxy(ctx context.Context, auth *coreauth.Auth, probe bool) (coreauth.ResolvedProxy, error) {
	if auth == nil {
		return coreauth.ResolvedProxy{}, nil
	}
	if explicit := strings.TrimSpace(auth.ProxyURL); explicit != "" {
		setting, errParse := proxyutil.Parse(explicit)
		if errParse != nil || setting.Mode == proxyutil.ModeProxy {
			return coreauth.ResolvedProxy{}, &UnavailableError{Cause: errParse}
		}
		return coreauth.ResolvedProxy{URL: explicit, Source: "auth"}, nil
	}
	snapshot := m.snapshot()
	if snapshot == nil {
		return coreauth.ResolvedProxy{}, nil
	}
	targets, matched := internalconfig.MatchProxyRuleTargets(snapshot.rules, auth.Provider, authPriority(auth))
	if matched {
		for _, target := range targets {
			if target.Direct {
				if probe {
					return coreauth.ResolvedProxy{URL: "direct", Source: "direct"}, nil
				}
				unlock, errLock := m.lockBinding(ctx, auth.ID)
				if errLock != nil {
					return coreauth.ResolvedProxy{}, errLock
				}
				defer unlock()
				return m.resolveRuleBinding(ctx, snapshot, auth.ID, coreauth.ChatGPTWebCredentialUID(auth), []internalconfig.ProxyRuleTargetConfig{target}, reuseBinding)
			}
		}
		return coreauth.ResolvedProxy{}, &UnavailableError{Pool: firstTargetPool(targets)}
	}
	if snapshot.globalURL != "" {
		setting, errParse := proxyutil.Parse(snapshot.globalURL)
		if errParse != nil || setting.Mode == proxyutil.ModeProxy {
			return coreauth.ResolvedProxy{}, &UnavailableError{Cause: errParse}
		}
		return coreauth.ResolvedProxy{URL: snapshot.globalURL, Source: "global"}, nil
	}
	return coreauth.ResolvedProxy{Source: "inherit"}, nil
}

func (m *Manager) lockBinding(ctx context.Context, authID string) (func(), error) {
	key := strings.TrimSpace(authID)
	if key == "" {
		key = "__anonymous__"
	}
	created := &bindingLock{semaphore: make(chan struct{}, 1)}
	created.semaphore <- struct{}{}
	raw, _ := m.bindLocks.LoadOrStore(key, created)
	lock := raw.(*bindingLock)
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-lock.semaphore:
		return func() { lock.semaphore <- struct{}{} }, nil
	}
}

func firstTargetPool(targets []internalconfig.ProxyRuleTargetConfig) string {
	for _, target := range targets {
		if target.Pool != "" {
			return target.Pool
		}
	}
	return "direct"
}

func proxyRuleTargetKey(target internalconfig.ProxyRuleTargetConfig) string {
	if target.Direct {
		return "direct"
	}
	return "pool:" + strings.ToLower(strings.TrimSpace(target.Pool))
}

func bindingMatchesRuleTarget(binding Binding, target internalconfig.ProxyRuleTargetConfig) bool {
	if target.Direct {
		return binding.Direct
	}
	return !binding.Direct && strings.EqualFold(strings.TrimSpace(binding.Pool), strings.TrimSpace(target.Pool))
}

func bindingMatchesRuleTargets(binding Binding, targets []internalconfig.ProxyRuleTargetConfig) bool {
	for _, target := range targets {
		if bindingMatchesRuleTarget(binding, target) {
			return true
		}
	}
	return false
}

type ruleBindingMode uint8

const (
	reuseBinding ruleBindingMode = iota
	replaceBinding
	probeBinding
)

func (m *Manager) resolveRuleBinding(ctx context.Context, snapshot *configSnapshot, authID, credentialUID string, targets []internalconfig.ProxyRuleTargetConfig, mode ruleBindingMode) (coreauth.ResolvedProxy, error) {
	if ctx != nil && ctx.Err() != nil {
		return coreauth.ResolvedProxy{}, ctx.Err()
	}
	credentialUID = strings.TrimSpace(credentialUID)
	attempted := make(map[string]struct{}, len(targets))
	m.mu.RLock()
	current, hasCurrent := m.bindings[authID]
	m.mu.RUnlock()
	if hasCurrent && bindingCredentialGenerationMatches(current.CredentialUID, credentialUID) && bindingMatchesRuleTargets(current, targets) && mode != replaceBinding {
		if current.Direct {
			if mode != probeBinding && credentialUID != "" && strings.TrimSpace(current.CredentialUID) == "" {
				current.CredentialUID = credentialUID
				if errSave := m.saveBindingForSnapshot(snapshot, current); errSave != nil {
					return coreauth.ResolvedProxy{}, errSave
				}
			}
			return resolvedProxy(current, "direct"), nil
		}
		resolved, errResolve := m.resolvePoolBinding(ctx, snapshot, authID, credentialUID, current.Pool, mode)
		if errResolve == nil || errors.Is(errResolve, errProxyConfigurationChanged) {
			return resolved, errResolve
		}
		if ctx != nil && ctx.Err() != nil {
			return coreauth.ResolvedProxy{}, ctx.Err()
		}
		attempted["pool:"+strings.ToLower(strings.TrimSpace(current.Pool))] = struct{}{}
	}

	var (
		earliestRetry time.Time
		lastErr       error
	)
	for len(attempted) < len(targets) {
		if ctx != nil && ctx.Err() != nil {
			return coreauth.ResolvedProxy{}, ctx.Err()
		}
		target, release, ok := m.reserveBestRuleTarget(snapshot, targets, attempted)
		if !ok {
			break
		}
		key := proxyRuleTargetKey(target)
		attempted[key] = struct{}{}
		if ctx != nil && ctx.Err() != nil {
			release()
			return coreauth.ResolvedProxy{}, ctx.Err()
		}
		var (
			resolved   coreauth.ResolvedProxy
			errResolve error
		)
		if target.Direct && mode == probeBinding {
			resolved = coreauth.ResolvedProxy{URL: "direct", Source: "direct"}
		} else if target.Direct {
			resolved, errResolve = m.resolveDirectBinding(snapshot, authID, credentialUID)
		} else {
			resolved, errResolve = m.resolvePoolBinding(ctx, snapshot, authID, credentialUID, target.Pool, mode)
		}
		release()
		if errResolve == nil || errors.Is(errResolve, errProxyConfigurationChanged) {
			return resolved, errResolve
		}
		if ctx != nil && ctx.Err() != nil {
			return coreauth.ResolvedProxy{}, ctx.Err()
		}
		lastErr = errResolve
		var unavailable *UnavailableError
		if errors.As(errResolve, &unavailable) && !unavailable.RetryTime.IsZero() && (earliestRetry.IsZero() || unavailable.RetryTime.Before(earliestRetry)) {
			earliestRetry = unavailable.RetryTime
		}
	}
	return coreauth.ResolvedProxy{}, &UnavailableError{Pool: firstTargetPool(targets), RetryTime: earliestRetry, Cause: lastErr}
}

func (m *Manager) reserveBestRuleTarget(snapshot *configSnapshot, targets []internalconfig.ProxyRuleTargetConfig, attempted map[string]struct{}) (internalconfig.ProxyRuleTargetConfig, func(), bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	bestIndex := -1
	bestPriority := 0
	bestUsed := 0
	bestCapacity := 1
	bestKey := ""
	for index, target := range targets {
		key := proxyRuleTargetKey(target)
		if _, seen := attempted[key]; seen {
			continue
		}
		capacity := 1
		if !target.Direct {
			pool, exists := snapshot.pools[strings.ToLower(strings.TrimSpace(target.Pool))]
			if !exists {
				continue
			}
			capacity = poolCandidateCount(pool)
			if capacity < 1 {
				continue
			}
		}
		used := m.targetReserved[key]
		for _, binding := range m.bindings {
			if bindingMatchesRuleTarget(binding, target) {
				used++
			}
		}
		if bestIndex < 0 || target.Priority > bestPriority || target.Priority == bestPriority && (int64(used)*int64(bestCapacity) < int64(bestUsed)*int64(capacity) || int64(used)*int64(bestCapacity) == int64(bestUsed)*int64(capacity) && key < bestKey) {
			bestIndex = index
			bestPriority = target.Priority
			bestUsed = used
			bestCapacity = capacity
			bestKey = key
		}
	}
	if bestIndex < 0 {
		return internalconfig.ProxyRuleTargetConfig{}, func() {}, false
	}
	target := targets[bestIndex]
	key := proxyRuleTargetKey(target)
	m.targetReserved[key]++
	var once sync.Once
	return target, func() {
		once.Do(func() {
			m.mu.Lock()
			if m.targetReserved[key] <= 1 {
				delete(m.targetReserved, key)
			} else {
				m.targetReserved[key]--
			}
			m.mu.Unlock()
		})
	}, true
}

func (m *Manager) resolveDirectBinding(snapshot *configSnapshot, authID, credentialUID string) (coreauth.ResolvedProxy, error) {
	bindingID, errID := randomBindingID(m.random)
	if errID != nil {
		return coreauth.ResolvedProxy{}, errID
	}
	binding := Binding{
		ID:            bindingID,
		AuthID:        authID,
		CredentialUID: strings.TrimSpace(credentialUID),
		Direct:        true,
		BoundAt:       m.now().UTC(),
	}
	if errSave := m.saveBindingForSnapshot(snapshot, binding); errSave != nil {
		return coreauth.ResolvedProxy{}, errSave
	}
	return resolvedProxy(binding, "direct"), nil
}
