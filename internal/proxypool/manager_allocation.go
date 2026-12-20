package proxypool

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math/big"
	"strconv"
	"strings"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

func (m *Manager) resolvePoolBinding(ctx context.Context, snapshot *configSnapshot, authID, credentialUID, poolName string, mode ruleBindingMode) (coreauth.ResolvedProxy, error) {
	pool, exists := snapshot.pools[strings.ToLower(strings.TrimSpace(poolName))]
	if !exists {
		return coreauth.ResolvedProxy{}, &UnavailableError{Pool: poolName}
	}

	m.mu.RLock()
	current, hasCurrent := m.bindings[authID]
	m.mu.RUnlock()
	currentURL := ""
	credentialUID = strings.TrimSpace(credentialUID)
	currentGenerationMatches := bindingCredentialGenerationMatches(current.CredentialUID, credentialUID)
	if hasCurrent && currentGenerationMatches && strings.EqualFold(current.Pool, pool.config.Name) {
		if resolvedURL, valid := resolveBindingURL(pool, current); valid {
			if mode != probeBinding && credentialUID != "" && strings.TrimSpace(current.CredentialUID) == "" {
				current.CredentialUID = credentialUID
				if errSave := m.saveBindingForSnapshot(snapshot, current); errSave != nil {
					if errors.Is(errSave, errProxyConfigurationChanged) {
						return coreauth.ResolvedProxy{}, errSave
					}
					return coreauth.ResolvedProxy{}, &UnavailableError{Pool: pool.config.Name, Cause: errSave}
				}
			}
			currentURL = resolvedURL
			if mode != replaceBinding {
				usable, errUsable := m.bindingUsable(ctx, snapshot, current, resolvedURL)
				if errUsable != nil {
					return coreauth.ResolvedProxy{}, errUsable
				}
				if usable {
					if m.snapshot() != snapshot {
						return coreauth.ResolvedProxy{}, errProxyConfigurationChanged
					}
					return resolvedProxy(current, resolvedURL), nil
				}
			}
		}
	}

	binding, resolvedURL, retryAt, errAllocate := m.allocateBinding(ctx, snapshot, pool, authID, currentURL)
	if errAllocate != nil {
		if ctx != nil && ctx.Err() != nil {
			return coreauth.ResolvedProxy{}, ctx.Err()
		}
		return coreauth.ResolvedProxy{}, &UnavailableError{Pool: pool.config.Name, RetryTime: retryAt, Cause: errAllocate}
	}
	binding.CredentialUID = credentialUID
	defer m.releaseSpreadReservation(binding.ID)
	if mode == probeBinding {
		m.deleteHealth(binding.ID)
		return coreauth.ResolvedProxy{URL: resolvedURL, Source: "pool"}, nil
	}
	if errSave := m.saveBindingForSnapshot(snapshot, binding); errSave != nil {
		m.deleteHealth(binding.ID)
		if errors.Is(errSave, errProxyConfigurationChanged) {
			return coreauth.ResolvedProxy{}, errSave
		}
		return coreauth.ResolvedProxy{}, &UnavailableError{Pool: pool.config.Name, Cause: errSave}
	}
	return resolvedProxy(binding, resolvedURL), nil
}

func resolvedProxy(binding Binding, resolvedURL string) coreauth.ResolvedProxy {
	if binding.Direct {
		return coreauth.ResolvedProxy{URL: "direct", Source: "direct"}
	}
	return coreauth.ResolvedProxy{URL: resolvedURL, Source: "pool", BindingID: binding.ID}
}

func resolveBindingURL(pool runtimePool, binding Binding) (string, bool) {
	entry, exists := pool.byID[strings.ToLower(strings.TrimSpace(binding.Entry))]
	if !exists {
		return "", false
	}
	resolvedURL, errExpand := proxyutil.ExpandURLTemplateValues(entry.config.URLTemplate, binding.PlaceholderValues)
	if errExpand != nil {
		return "", false
	}
	if entry.ports.Count() > 0 {
		if !entry.ports.Contains(binding.Port) {
			return "", false
		}
		var errPort error
		resolvedURL, errPort = proxyutil.WithPort(resolvedURL, binding.Port)
		if errPort != nil {
			return "", false
		}
	} else if binding.Port != 0 {
		return "", false
	}
	setting, errParse := proxyutil.Parse(resolvedURL)
	return resolvedURL, errParse == nil && setting.Mode == proxyutil.ModeProxy
}

func (m *Manager) bindingUsable(ctx context.Context, snapshot *configSnapshot, binding Binding, resolvedURL string) (bool, error) {
	if ctx != nil && ctx.Err() != nil {
		return false, ctx.Err()
	}
	if binding.Direct {
		return true, nil
	}
	m.mu.RLock()
	health, known := m.health[binding.ID]
	m.mu.RUnlock()
	now := m.now()
	if known && health.Generation == snapshot.generation && !health.OK && now.Before(health.RetryAfter) {
		return false, nil
	}
	if known && health.Generation == snapshot.generation && health.OK && now.Before(health.RetryAfter) {
		return true, nil
	}
	probeEpoch := m.nextProbeEpoch()
	result := m.checkProxy(ctx, resolvedURL)
	if ctx != nil && ctx.Err() != nil {
		return false, ctx.Err()
	}
	m.storeBoundHealth(snapshot, binding, resolvedURL, result, probeEpoch)
	return result.OK, nil
}

func (m *Manager) allocateBinding(ctx context.Context, snapshot *configSnapshot, pool runtimePool, authID, excludedURL string) (Binding, string, time.Time, error) {
	if pool.config.SpreadBindings {
		return m.allocateSpreadBinding(ctx, snapshot, pool, authID, excludedURL)
	}
	attempts := pool.config.BindAttempts
	if attempts < 1 {
		attempts = internalconfig.DefaultProxyPoolBindAttempts
	}
	remaining := poolCandidateCount(pool)
	if remaining == 0 {
		return Binding{}, "", time.Time{}, errors.New("proxy pool has no entries")
	}
	maxDraws := attempts*10 + len(pool.entries)
	if maxDraws > remaining {
		maxDraws = remaining
	}
	swaps := make(map[int]int, maxDraws)
	seen := make(map[string]struct{}, attempts)
	var (
		earliestRetry time.Time
		lastErr       error
	)
	for probes, draws := 0, 0; probes < attempts && draws < maxDraws && remaining > 0; draws++ {
		if ctx != nil && ctx.Err() != nil {
			return Binding{}, "", time.Time{}, ctx.Err()
		}
		pick, errRandom := randomInt(m.random, remaining)
		if errRandom != nil {
			return Binding{}, "", time.Time{}, errRandom
		}
		ordinal := pick
		if mapped, ok := swaps[pick]; ok {
			ordinal = mapped
		}
		last := remaining - 1
		lastOrdinal := last
		if mapped, ok := swaps[last]; ok {
			lastOrdinal = mapped
		}
		delete(swaps, last)
		if pick != last {
			swaps[pick] = lastOrdinal
		}
		remaining--

		binding, resolvedURL, errCandidate := m.bindingAtOrdinal(pool, authID, ordinal)
		if errCandidate != nil {
			lastErr = errCandidate
			continue
		}
		fingerprint := proxyURLFingerprint(resolvedURL)
		if resolvedURL == excludedURL {
			continue
		}
		if _, duplicate := seen[fingerprint]; duplicate {
			continue
		}
		seen[fingerprint] = struct{}{}
		probes++
		probeEpoch := m.nextProbeEpoch()
		result := m.checkProxy(ctx, resolvedURL)
		if ctx != nil && ctx.Err() != nil {
			return Binding{}, "", time.Time{}, ctx.Err()
		}
		m.storeHealth(snapshot, binding, resolvedURL, result, probeEpoch)
		if result.OK {
			return binding, resolvedURL, time.Time{}, nil
		}
		m.deleteHealth(binding.ID)
		lastErr = errors.New("proxy health check failed")
	}
	if lastErr == nil {
		lastErr = errors.New("proxy pool has no distinct candidate")
	}
	return Binding{}, "", earliestRetry, lastErr
}

func (m *Manager) allocateSpreadBinding(ctx context.Context, snapshot *configSnapshot, pool runtimePool, authID, excludedURL string) (Binding, string, time.Time, error) {
	attempts := pool.config.BindAttempts
	if attempts < 1 {
		attempts = internalconfig.DefaultProxyPoolBindAttempts
	}
	attemptedOrdinals := make(map[int]struct{}, attempts)
	attemptedFingerprints := make(map[string]struct{}, attempts)
	var (
		earliestRetry time.Time
		lastErr       error
	)
	for probes := 0; probes < attempts; probes++ {
		if ctx != nil && ctx.Err() != nil {
			return Binding{}, "", time.Time{}, ctx.Err()
		}
		binding, resolvedURL, ordinal, errReserve := m.reserveSpreadBinding(pool, authID, excludedURL, attemptedOrdinals, attemptedFingerprints)
		if errReserve != nil {
			lastErr = errReserve
			break
		}
		attemptedOrdinals[ordinal] = struct{}{}
		attemptedFingerprints[proxyURLFingerprint(resolvedURL)] = struct{}{}
		probeEpoch := m.nextProbeEpoch()
		result := m.checkProxy(ctx, resolvedURL)
		if ctx != nil && ctx.Err() != nil {
			m.releaseSpreadReservation(binding.ID)
			return Binding{}, "", time.Time{}, ctx.Err()
		}
		m.storeHealth(snapshot, binding, resolvedURL, result, probeEpoch)
		if result.OK {
			return binding, resolvedURL, time.Time{}, nil
		}
		m.deleteHealth(binding.ID)
		m.releaseSpreadReservation(binding.ID)
		lastErr = errors.New("proxy health check failed")
	}
	if lastErr == nil {
		lastErr = errors.New("proxy pool has no distinct candidate")
	}
	return Binding{}, "", earliestRetry, lastErr
}

func (m *Manager) reserveSpreadBinding(pool runtimePool, authID, excludedURL string, attemptedOrdinals map[int]struct{}, attemptedFingerprints map[string]struct{}) (Binding, string, int, error) {
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	counts, usedFingerprints := spreadBindingUsage(pool, m.bindings, m.reserved)
	total := poolCandidateCount(pool)
	if total == 0 {
		return Binding{}, "", 0, errors.New("proxy pool has no entries")
	}
	const maxPlaceholderDraws = 8
	for selection := 0; selection < total; selection++ {
		start, errRandom := randomInt(m.random, total)
		if errRandom != nil {
			return Binding{}, "", 0, errRandom
		}
		ordinal := pickSpreadOrdinal(pool, counts, attemptedOrdinals, start, false)
		if ordinal < 0 {
			ordinal = pickSpreadOrdinal(pool, counts, attemptedOrdinals, start, true)
		}
		if ordinal < 0 {
			break
		}
		entry, _, ok := poolEntryAtOrdinal(pool, ordinal)
		if !ok {
			attemptedOrdinals[ordinal] = struct{}{}
			continue
		}
		draws := 1
		if entryHasPlaceholder(entry) {
			draws = maxPlaceholderDraws
		}
		var lastBinding Binding
		var lastURL string
		for draw := 0; draw < draws; draw++ {
			binding, resolvedURL, errCandidate := m.bindingAtOrdinal(pool, authID, ordinal)
			if errCandidate != nil {
				return Binding{}, "", 0, errCandidate
			}
			lastBinding = binding
			lastURL = resolvedURL
			if resolvedURL == excludedURL {
				continue
			}
			if !entryHasPlaceholder(entry) {
				m.reserved[binding.ID] = cloneBinding(binding)
				return binding, resolvedURL, ordinal, nil
			}
			fingerprint := proxyURLFingerprint(resolvedURL)
			_, used := usedFingerprints[fingerprint]
			_, attempted := attemptedFingerprints[fingerprint]
			if !used && !attempted {
				m.reserved[binding.ID] = cloneBinding(binding)
				return binding, resolvedURL, ordinal, nil
			}
		}
		if lastURL != "" && lastURL != excludedURL {
			m.reserved[lastBinding.ID] = cloneBinding(lastBinding)
			return lastBinding, lastURL, ordinal, nil
		}
		attemptedOrdinals[ordinal] = struct{}{}
	}
	return Binding{}, "", 0, errors.New("proxy pool has no distinct candidate")
}

func (m *Manager) releaseSpreadReservation(bindingID string) {
	if m == nil || strings.TrimSpace(bindingID) == "" {
		return
	}
	m.mu.Lock()
	delete(m.reserved, bindingID)
	m.mu.Unlock()
}

func spreadBindingUsage(pool runtimePool, bindings map[string]Binding, reserved map[string]Binding) (map[string]int, map[string]struct{}) {
	counts := make(map[string]int, len(bindings)+len(reserved))
	fingerprints := make(map[string]struct{}, len(bindings)+len(reserved))
	add := func(binding Binding) {
		if !strings.EqualFold(strings.TrimSpace(binding.Pool), strings.TrimSpace(pool.config.Name)) {
			return
		}
		resolvedURL, valid := resolveBindingURL(pool, binding)
		if !valid {
			return
		}
		entry, exists := pool.byID[strings.ToLower(strings.TrimSpace(binding.Entry))]
		if !exists {
			return
		}
		if key, static := spreadLogicalNodeKey(entry, binding.Port); static {
			counts[key]++
		}
		if entryHasPlaceholder(entry) {
			fingerprints[proxyURLFingerprint(resolvedURL)] = struct{}{}
		}
	}
	for _, binding := range bindings {
		add(binding)
	}
	for _, binding := range reserved {
		add(binding)
	}
	return counts, fingerprints
}

func pickSpreadOrdinal(pool runtimePool, counts map[string]int, attempted map[int]struct{}, start int, allowPlaceholderRetry bool) int {
	total := poolCandidateCount(pool)
	bestOrdinal := -1
	bestLoad := -1
	for offset := 0; offset < total; offset++ {
		ordinal := (start + offset) % total
		_, wasAttempted := attempted[ordinal]
		entry, port, ok := poolEntryAtOrdinal(pool, ordinal)
		if !ok {
			continue
		}
		if wasAttempted && (!allowPlaceholderRetry || !entryHasPlaceholder(entry)) {
			continue
		}
		load := 0
		if key, static := spreadLogicalNodeKey(entry, port); static {
			load = counts[key]
		}
		if load == 0 {
			return ordinal
		}
		if bestOrdinal < 0 || load < bestLoad {
			bestOrdinal = ordinal
			bestLoad = load
		}
	}
	return bestOrdinal
}

func spreadLogicalNodeKey(entry runtimeEntry, port int) (string, bool) {
	entryID := strings.ToLower(strings.TrimSpace(entry.config.ID))
	if port > 0 {
		return entryID + "\x00" + strconv.Itoa(port), true
	}
	if entryHasPlaceholder(entry) {
		return "", false
	}
	return entryID + "\x00fixed", true
}

func entryHasPlaceholder(entry runtimeEntry) bool {
	return strings.Contains(entry.config.URLTemplate, "{")
}

func (m *Manager) randomBinding(pool runtimePool, authID string) (Binding, string, error) {
	total := poolCandidateCount(pool)
	if total == 0 {
		return Binding{}, "", errors.New("proxy pool has no entries")
	}
	ordinal, errRandom := randomInt(m.random, total)
	if errRandom != nil {
		return Binding{}, "", errRandom
	}
	return m.bindingAtOrdinal(pool, authID, ordinal)
}

func poolCandidateCount(pool runtimePool) int {
	total := 0
	for _, entry := range pool.entries {
		weight := entry.ports.Count()
		if weight == 0 {
			weight = 1
		}
		total += weight
	}
	return total
}

func (m *Manager) bindingAtOrdinal(pool runtimePool, authID string, ordinal int) (Binding, string, error) {
	selected, port, ok := poolEntryAtOrdinal(pool, ordinal)
	if !ok {
		return Binding{}, "", errors.New("proxy candidate ordinal is out of range")
	}
	resolvedURL, values, errExpand := proxyutil.ExpandURLTemplate(selected.config.URLTemplate, pool.config.PlaceholderCharset, m.random)
	if errExpand != nil {
		return Binding{}, "", errExpand
	}
	if port > 0 {
		var errPort error
		resolvedURL, errPort = proxyutil.WithPort(resolvedURL, port)
		if errPort != nil {
			return Binding{}, "", errPort
		}
	}
	bindingID, errID := randomBindingID(m.random)
	if errID != nil {
		return Binding{}, "", errID
	}
	binding := Binding{
		ID:                bindingID,
		AuthID:            authID,
		Pool:              pool.config.Name,
		Entry:             selected.config.ID,
		Port:              port,
		PlaceholderValues: append([]string(nil), values...),
		BoundAt:           m.now().UTC(),
	}
	return binding, resolvedURL, nil
}

func poolEntryAtOrdinal(pool runtimePool, ordinal int) (runtimeEntry, int, bool) {
	if ordinal < 0 || ordinal >= poolCandidateCount(pool) {
		return runtimeEntry{}, 0, false
	}
	for _, entry := range pool.entries {
		weight := entry.ports.Count()
		if weight == 0 {
			weight = 1
		}
		if ordinal >= weight {
			ordinal -= weight
			continue
		}
		port := 0
		if entry.ports.Count() > 0 {
			port, _ = entry.ports.PortAt(ordinal)
		}
		return entry, port, true
	}
	return runtimeEntry{}, 0, false
}

func randomInt(source io.Reader, max int) (int, error) {
	if max <= 0 {
		return 0, errors.New("random upper bound must be positive")
	}
	value, errRandom := rand.Int(source, big.NewInt(int64(max)))
	if errRandom != nil {
		return 0, errRandom
	}
	return int(value.Int64()), nil
}

func randomBindingID(source io.Reader) (string, error) {
	value := make([]byte, 16)
	if _, errRead := io.ReadFull(source, value); errRead != nil {
		return "", errRead
	}
	return hex.EncodeToString(value), nil
}

func proxyURLFingerprint(raw string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(raw)))
	return hex.EncodeToString(sum[:16])
}

func (m *Manager) nextProbeEpoch() uint64 {
	if m == nil {
		return 0
	}
	return m.probeSeq.Add(1)
}
