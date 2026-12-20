package proxypool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxyregion"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	log "github.com/sirupsen/logrus"
)

func (m *Manager) storeHealth(snapshot *configSnapshot, binding Binding, resolvedURL string, result TraceResult, probeEpoch uint64) nodeHealth {
	health := m.newHealth(snapshot, binding, resolvedURL, result, probeEpoch)
	m.mu.Lock()
	previous := m.health[binding.ID]
	stored := false
	if result.OK {
		copy := result
		health.LastSuccess = &copy
	} else {
		health.LastSuccess = previous.LastSuccess
	}

	if current := m.config.Load(); current != nil && current.generation == snapshot.generation && previous.ProbeEpoch <= probeEpoch {
		m.health[binding.ID] = health
		stored = true

	}
	m.mu.Unlock()
	if stored && m.exits != nil {
		m.exits.importHealth(snapshot, binding, resolvedURL, health.TraceResult)
	}

	return health
}

func (m *Manager) storeBoundHealth(snapshot *configSnapshot, binding Binding, resolvedURL string, result TraceResult, probeEpoch uint64) (nodeHealth, bool) {
	return m.storeBoundHealthInternal(snapshot, binding, resolvedURL, result, probeEpoch, false)
}

func (m *Manager) storeBoundHealthWithThreshold(snapshot *configSnapshot, binding Binding, resolvedURL string, result TraceResult, probeEpoch uint64) (nodeHealth, bool) {
	return m.storeBoundHealthInternal(snapshot, binding, resolvedURL, result, probeEpoch, true)
}

func (m *Manager) storeBoundHealthInternal(snapshot *configSnapshot, binding Binding, resolvedURL string, result TraceResult, probeEpoch uint64, applyThreshold bool) (nodeHealth, bool) {
	health := m.newHealth(snapshot, binding, resolvedURL, result, probeEpoch)
	m.mu.Lock()
	currentSnapshot := m.config.Load()
	currentBinding, bound := m.bindings[binding.AuthID]
	previous := m.health[binding.ID]
	if result.OK {
		copy := result
		health.LastSuccess = &copy
	} else {
		health.LastSuccess = previous.LastSuccess
	}
	if currentSnapshot != nil && currentSnapshot.generation == snapshot.generation && bound && currentBinding.ID == binding.ID && previous.ProbeEpoch <= probeEpoch {
		previousKnown := previous.Generation == snapshot.generation
		if !previousKnown {
			previous = nodeHealth{}
		}
		if result.OK {
			health.FailureStreak = 0
		} else {
			health.FailureStreak = previous.FailureStreak
			if health.FailureStreak < int(^uint(0)>>1) {
				health.FailureStreak++
			}
			threshold := snapshot.health.FailureThreshold
			if threshold < 1 {
				threshold = internalconfig.DefaultProxyHealthFailureThreshold
			}
			if applyThreshold && health.FailureStreak < threshold && (!previousKnown || previous.OK) {
				health.OK = true
			}
		}
		m.health[binding.ID] = health
		m.mu.Unlock()
		if m.exits != nil {
			m.exits.importHealth(snapshot, binding, resolvedURL, result)
		}

		return health, true
	}
	m.mu.Unlock()
	return health, false
}

func (m *Manager) newHealth(snapshot *configSnapshot, binding Binding, resolvedURL string, result TraceResult, probeEpoch uint64) nodeHealth {
	interval := time.Duration(internalconfig.DefaultProxyPoolCheckIntervalSeconds) * time.Second
	if pool, exists := snapshot.pools[strings.ToLower(binding.Pool)]; exists && pool.config.CheckIntervalSeconds > 0 {
		interval = time.Duration(pool.config.CheckIntervalSeconds) * time.Second
	}
	health := nodeHealth{
		TraceResult: result,
		Pool:        binding.Pool,
		Entry:       binding.Entry,
		BindingID:   binding.ID,
		MaskedURL:   proxyutil.MaskProxyURL(resolvedURL),
		RetryAfter:  m.now().Add(interval),
		Generation:  snapshot.generation,
		ProbeEpoch:  probeEpoch,
	}
	if health.CheckedAt.IsZero() {
		health.CheckedAt = m.now().UTC()
	}
	return health
}

func (m *Manager) deleteHealth(bindingID string) {
	if m == nil || bindingID == "" {
		return
	}
	m.mu.Lock()
	delete(m.health, bindingID)
	m.mu.Unlock()
	if m.exits != nil {
		m.exits.forget(bindingID)
	}
	if m.regions != nil {
		m.regions.ForgetBinding(bindingID)
	}
}

// ReportFailure implements coreauth.ProxyResolver. Only proxy infrastructure
// failures are converted; provider and request errors remain unchanged.
func (m *Manager) ReportFailure(ctx context.Context, auth *coreauth.Auth, err error) error {
	if err == nil || auth == nil || auth.EffectiveProxyBindingID() == "" {
		return err
	}
	var unavailable *UnavailableError
	if errors.As(err, &unavailable) {
		return err
	}
	if ctx != nil && ctx.Err() != nil {
		return err
	}
	definitive := isProxyInfrastructureError(err)
	ambiguous := isAmbiguousProxyInfrastructureError(err)
	if !definitive && !ambiguous {
		return err
	}
	bindingID := auth.EffectiveProxyBindingID()
	bindingAuthID := auth.EffectiveProxyAuthID()
	m.mu.RLock()
	binding, exists := m.bindings[bindingAuthID]
	m.mu.RUnlock()
	if !exists || binding.ID != bindingID {
		return err
	}
	snapshot := m.snapshot()
	if snapshot == nil {
		return err
	}
	resolvedURL, valid := m.bindingURL(snapshot, binding)
	if !valid {
		resolvedURL = auth.EffectiveProxyURL()
	}
	if ambiguous && !definitive {
		probeEpoch := m.nextProbeEpoch()
		result := m.checkProxy(ctx, resolvedURL)
		if ctx != nil && ctx.Err() != nil {
			return err
		}
		health, stored := m.storeBoundHealth(snapshot, binding, resolvedURL, result, probeEpoch)
		if !stored {
			return err
		}
		if result.OK {
			return err
		}
		return &UnavailableError{Pool: binding.Pool, RetryTime: health.RetryAfter, Cause: err}
	}
	probeEpoch := m.nextProbeEpoch()
	result := TraceResult{CheckedAt: m.now().UTC(), Error: "request_failed", Message: "proxy request failed"}
	health, stored := m.storeBoundHealth(snapshot, binding, resolvedURL, result, probeEpoch)
	if !stored {
		return err
	}
	log.WithFields(log.Fields{
		"auth_id": bindingAuthID,
		"pool":    binding.Pool,
		"entry":   binding.Entry,
		"proxy":   proxyutil.MaskProxyURL(resolvedURL),
	}).Debug("marked proxy binding unhealthy after request failure")
	return &UnavailableError{Pool: binding.Pool, RetryTime: health.RetryAfter, Cause: err}
}

func isProxyInfrastructureError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	type statusError interface{ StatusCode() int }
	var status statusError
	if errors.As(err, &status) {
		if status.StatusCode() == http.StatusProxyAuthRequired {
			return true
		}
	}
	type proxyInfrastructureError interface {
		ProxyInfrastructureError() bool
	}
	var proxyFailure proxyInfrastructureError
	if errors.As(err, &proxyFailure) && proxyFailure.ProxyInfrastructureError() {
		return true
	}
	message := strings.ToLower(err.Error())
	for _, marker := range []string{
		"proxyconnect", "proxy authentication", "proxy tunnel", "socks connect",
	} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}

func isAmbiguousProxyInfrastructureError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	message := strings.ToLower(strings.TrimSpace(err.Error()))
	for _, marker := range []string{
		"connection refused", "connection reset", "no such host", "network is unreachable",
		"tls handshake", "use of closed network connection", "unexpected eof", "bad gateway", "forbidden",
	} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}

func (m *Manager) bindingURL(snapshot *configSnapshot, binding Binding) (string, bool) {
	if binding.Direct {
		return "direct", true
	}
	pool, exists := snapshot.pools[strings.ToLower(binding.Pool)]
	if !exists {
		return "", false
	}
	return resolveBindingURL(pool, binding)
}

func (m *Manager) saveBinding(binding Binding) error {
	defer m.NotifyRegionConsumer(binding.AuthID)
	if strings.TrimSpace(binding.AuthID) == "" || strings.TrimSpace(binding.ID) == "" {
		return errors.New("proxy binding is incomplete")
	}
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	m.mu.Lock()
	previous, hadPrevious := m.bindings[binding.AuthID]
	m.bindings[binding.AuthID] = cloneBinding(binding)
	snapshot := cloneBindings(m.bindings)
	m.mu.Unlock()
	if errPersist := m.persistBindings(snapshot); errPersist != nil {
		m.mu.Lock()
		if current, exists := m.bindings[binding.AuthID]; exists && current.ID == binding.ID {
			if hadPrevious {
				m.bindings[binding.AuthID] = previous
			} else {
				delete(m.bindings, binding.AuthID)
			}
		}
		m.mu.Unlock()
		return errPersist
	}
	if hadPrevious && previous.ID != binding.ID {
		m.deleteHealth(previous.ID)
	}
	return nil
}

func (m *Manager) saveBindingForSnapshot(snapshot *configSnapshot, binding Binding) error {
	if snapshot == nil {
		return errProxyConfigurationChanged
	}
	m.configMu.RLock()
	defer m.configMu.RUnlock()
	if m.config.Load() != snapshot {
		return errProxyConfigurationChanged
	}
	return m.saveBinding(binding)
}

func cloneBinding(binding Binding) Binding {
	binding.PlaceholderValues = append([]string(nil), binding.PlaceholderValues...)
	return binding
}

func cloneBindings(input map[string]Binding) map[string]Binding {
	out := make(map[string]Binding, len(input))
	for authID, binding := range input {
		out[authID] = cloneBinding(binding)
	}
	return out
}

func (m *Manager) loadBindings() error {
	if m == nil || m.statePath == "" {
		return nil
	}
	data, errRead := os.ReadFile(m.statePath)
	if errors.Is(errRead, os.ErrNotExist) {
		return nil
	}
	if errRead != nil {
		return fmt.Errorf("read proxy bindings: %w", errRead)
	}
	var state bindingStateFile
	if errDecode := json.Unmarshal(data, &state); errDecode != nil {
		return fmt.Errorf("decode proxy bindings: %w", errDecode)
	}
	if state.Version != 1 && state.Version != bindingStateVersion {
		return fmt.Errorf("unsupported proxy binding state version %d", state.Version)
	}
	for authID, binding := range state.Bindings {
		binding.AuthID = strings.TrimSpace(binding.AuthID)
		if binding.AuthID == "" {
			binding.AuthID = strings.TrimSpace(authID)
		}
		if binding.AuthID == "" || binding.ID == "" || (!binding.Direct && (binding.Pool == "" || binding.Entry == "")) {
			continue
		}
		m.bindings[binding.AuthID] = cloneBinding(binding)
	}
	return nil
}

func (m *Manager) persistBindings(bindings map[string]Binding) error {
	if m == nil || m.statePath == "" {
		return nil
	}
	state := bindingStateFile{Version: bindingStateVersion, Bindings: bindings}
	data, errMarshal := json.MarshalIndent(state, "", "  ")
	if errMarshal != nil {
		return errMarshal
	}
	directory := filepath.Dir(m.statePath)
	if errMkdir := os.MkdirAll(directory, 0o700); errMkdir != nil {
		return fmt.Errorf("create proxy binding directory: %w", errMkdir)
	}
	if errChmod := os.Chmod(directory, 0o700); errChmod != nil {
		return fmt.Errorf("secure proxy binding directory: %w", errChmod)
	}
	previousData, errReadPrevious := os.ReadFile(m.statePath)
	hadPrevious := errReadPrevious == nil
	if errReadPrevious != nil && !errors.Is(errReadPrevious, os.ErrNotExist) {
		return fmt.Errorf("read previous proxy bindings: %w", errReadPrevious)
	}
	if errReplace := replaceProxyBindingState(directory, m.statePath, data); errReplace != nil {
		return errReplace
	}
	syncDirectory := m.syncDir
	if syncDirectory == nil {
		syncDirectory = syncProxyBindingDirectory
	}
	if errSyncDirectory := syncDirectory(directory); errSyncDirectory != nil {
		errRollback := restoreProxyBindingState(directory, m.statePath, previousData, hadPrevious, syncDirectory)
		return errors.Join(
			fmt.Errorf("sync proxy binding directory: %w", errSyncDirectory),
			errRollback,
		)
	}
	return nil
}

func replaceProxyBindingState(directory, statePath string, data []byte) error {
	temp, errCreate := os.CreateTemp(directory, ".proxy-bindings-*")
	if errCreate != nil {
		return fmt.Errorf("create proxy binding temporary file: %w", errCreate)
	}
	tempName := temp.Name()
	removeTemp := true
	defer func() {
		if removeTemp {
			_ = os.Remove(tempName)
		}
	}()
	if errChmod := temp.Chmod(0o600); errChmod != nil {
		_ = temp.Close()
		return fmt.Errorf("secure proxy binding temporary file: %w", errChmod)
	}
	if _, errWrite := temp.Write(data); errWrite != nil {
		_ = temp.Close()
		return fmt.Errorf("write proxy bindings: %w", errWrite)
	}
	if errSync := temp.Sync(); errSync != nil {
		_ = temp.Close()
		return fmt.Errorf("sync proxy bindings: %w", errSync)
	}
	if errClose := temp.Close(); errClose != nil {
		return fmt.Errorf("close proxy bindings: %w", errClose)
	}
	if errRename := os.Rename(tempName, statePath); errRename != nil {
		return fmt.Errorf("replace proxy bindings: %w", errRename)
	}
	removeTemp = false
	return nil
}

func restoreProxyBindingState(directory, statePath string, previousData []byte, hadPrevious bool, syncDirectory func(string) error) error {
	if hadPrevious {
		if errReplace := replaceProxyBindingState(directory, statePath, previousData); errReplace != nil {
			return fmt.Errorf("restore previous proxy bindings: %w", errReplace)
		}
	} else if errRemove := os.Remove(statePath); errRemove != nil && !errors.Is(errRemove, os.ErrNotExist) {
		return fmt.Errorf("remove uncommitted proxy bindings: %w", errRemove)
	}
	if errSync := syncDirectory(directory); errSync != nil {
		return fmt.Errorf("sync restored proxy binding directory: %w", errSync)
	}
	return nil
}

// SortedBindings returns a stable internal snapshot for health and tests.
func (m *Manager) SortedBindings() []Binding {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	bindings := make([]Binding, 0, len(m.bindings))
	for _, binding := range m.bindings {
		bindings = append(bindings, cloneBinding(binding))
	}
	m.mu.RUnlock()
	sort.Slice(bindings, func(i, j int) bool { return bindings[i].AuthID < bindings[j].AuthID })
	return bindings
}

// IPRegions returns the shared, provider-independent metadata service.
func (m *Manager) IPRegions() *proxyregion.Service {
	if m == nil {
		return nil
	}
	return m.regions
}
