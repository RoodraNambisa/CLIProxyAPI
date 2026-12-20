package proxypool

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxyregion"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	"golang.org/x/sync/singleflight"
)

const (
	backgroundCheckMaxWait = 15 * time.Second
)

var errProxyConfigurationChanged = errors.New("proxy configuration changed")

type runtimeEntry struct {
	config internalconfig.ProxyPoolEntryConfig
	ports  proxyutil.PortSet
}

type runtimePool struct {
	config  internalconfig.ProxyPoolConfig
	entries []runtimeEntry
	byID    map[string]runtimeEntry
}

type configSnapshot struct {
	generation uint64
	signature  string
	globalURL  string
	rules      []internalconfig.ProxyRuleConfig
	pools      map[string]runtimePool
	health     internalconfig.ProxyHealthCheckConfig
}

type bindingLock struct {
	semaphore chan struct{}
}

type poolCheckLock struct {
	mutex sync.Mutex
}

type poolRoundState struct {
	Running     bool
	Total       int
	Completed   int
	Failed      int
	StartedAt   time.Time
	CompletedAt time.Time
	NextCheckAt time.Time
}

// Manager owns immutable proxy configuration snapshots, stable credential
// bindings, and runtime-only node health.
type Manager struct {
	checkFlights  singleflight.Group
	exits         *exitObserver
	regions       *proxyregion.Service
	regionConfig  atomic.Pointer[internalconfig.Config]
	regionChanges sync.Map
	regionAll     atomic.Bool
	config        atomic.Pointer[configSnapshot]
	configMu      sync.RWMutex
	probeSeq      atomic.Uint64

	mu             sync.RWMutex
	bindings       map[string]Binding
	health         map[string]nodeHealth
	reserved       map[string]Binding
	targetReserved map[string]int
	auths          AuthSource
	leaseMu        sync.RWMutex
	leases         map[string]int
	persistMu      sync.Mutex
	bindLocks      sync.Map
	checkLocks     sync.Map
	statePath      string
	random         io.Reader
	now            func() time.Time
	check          traceChecker
	syncDir        func(string) error
	admission      *checkAdmission

	lifecycleMu sync.Mutex
	cancel      context.CancelFunc
	done        chan struct{}
	wake        chan struct{}
	roundMu     sync.RWMutex
	rounds      map[string]poolRoundState

	taskMu      sync.Mutex
	taskContext context.Context
	taskCancel  context.CancelFunc
	taskWG      sync.WaitGroup
	checkTasks  map[string]*checkTaskState
	taskByPool  map[string]string
	taskOrder   []string
}

// NewManager creates a proxy-pool runtime and restores stable bindings.
func NewManager(configPath string, cfg *internalconfig.Config) (*Manager, error) {
	m := &Manager{
		regions:        proxyregion.New(context.Background(), cfg.EffectiveProxyIP()),
		bindings:       make(map[string]Binding),
		health:         make(map[string]nodeHealth),
		reserved:       make(map[string]Binding),
		targetReserved: make(map[string]int),
		leases:         make(map[string]int),
		statePath:      bindingStatePath(configPath),
		random:         rand.Reader,
		now:            time.Now,
		syncDir:        syncProxyBindingDirectory,
		admission:      newCheckAdmission(internalconfig.DefaultProxyHealthCheckConcurrency),
		wake:           make(chan struct{}, 1),
		rounds:         make(map[string]poolRoundState),
		checkTasks:     make(map[string]*checkTaskState),
		taskByPool:     make(map[string]string),
	}
	m.exits = newExitObserver(m)
	m.regions.SetOwnerValidator(m.regionOwnerActive)
	m.regions.SetObservationSource(m.regionObservation, m.ensureRegionObservation)
	m.regions.SetObservationDemand(m.demandRegionObservation)
	m.regions.SetManualSource(m.manualRegion)
	m.regions.SetManualSources(m.manualRegionSources)
	m.regions.SetReconciler(m.reconcileRegionChanges)
	if errLoad := m.loadBindings(); errLoad != nil {
		m.regions.Close()
		return nil, errLoad
	}
	if errConfig := m.UpdateConfig(cfg); errConfig != nil {
		m.regions.Close()
		return nil, errConfig
	}
	return m, nil
}

// HoldBinding keeps an unregistered credential's binding alive until the
// caller either registers the credential or abandons the acquisition.
func (m *Manager) HoldBinding(authID string) func() {
	if m == nil {
		return func() {}
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return func() {}
	}
	m.leaseMu.Lock()
	if m.leases == nil {
		m.leases = make(map[string]int)
	}
	m.leases[authID]++
	m.leaseMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			m.leaseMu.Lock()
			if count := m.leases[authID]; count > 1 {
				m.leases[authID] = count - 1
			} else {
				delete(m.leases, authID)
			}
			m.leaseMu.Unlock()
		})
	}
}

func (m *Manager) bindingLeaseActive(authID string) bool {
	if m == nil {
		return false
	}
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return false
	}
	m.leaseMu.RLock()
	active := m.leases[authID] > 0
	m.leaseMu.RUnlock()
	return active
}

func bindingStatePath(configPath string) string {
	configPath = strings.TrimSpace(configPath)
	if configPath == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(configPath), ".cli-proxy-api", "proxy-bindings.json")
}

// SetAuthSource sets the live credential source used by management and pruning.
func (m *Manager) SetAuthSource(source AuthSource) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.auths = source
	m.mu.Unlock()
	m.notifyAllRegions()
}

// UpdateConfig atomically replaces the normalized routing snapshot.
func (m *Manager) UpdateConfig(cfg *internalconfig.Config) error {
	return m.updateConfig(cfg, "", "")
}

// UpdateConfigWithPoolRename atomically updates routing configuration while
// preserving compatible stable bindings for an explicitly renamed pool.
func (m *Manager) UpdateConfigWithPoolRename(cfg *internalconfig.Config, oldName, newName string) error {
	return m.updateConfig(cfg, strings.TrimSpace(oldName), strings.TrimSpace(newName))
}

func (m *Manager) updateConfig(cfg *internalconfig.Config, oldPoolName, newPoolName string) error {
	defer func() {
		if m != nil {
			m.notifyAllRegions()
		}
	}()
	if m == nil {
		return nil
	}
	if cfg == nil {
		cfg = &internalconfig.Config{}
	}
	pools, rules, errNormalize := internalconfig.NormalizeProxyConfiguration(cfg.ProxyPools, cfg.ProxyRules)
	if errNormalize != nil {
		return errNormalize
	}
	healthConfig, errHealth := internalconfig.NormalizeProxyHealthCheckConfiguration(cfg.EffectiveProxyHealthCheck())
	if errHealth != nil {
		return errHealth
	}
	if err := cfg.ValidateProxyIP(); err != nil {
		return err
	}
	globalURL := strings.TrimSpace(cfg.ProxyURL)
	signature, errSignature := proxyConfigurationSignature(globalURL, pools, rules, healthConfig)
	if errSignature != nil {
		return errSignature
	}
	m.configMu.Lock()
	defer m.configMu.Unlock()
	previous := m.config.Load()
	renamePool := oldPoolName != "" && newPoolName != "" && !strings.EqualFold(oldPoolName, newPoolName)
	if previous != nil && previous.signature == signature && !renamePool {
		if m.regions != nil {
			regionSnapshot := *cfg
			m.regionConfig.Store(&regionSnapshot)
			return m.regions.UpdateConfig(cfg.EffectiveProxyIP())
		}
		return nil
	}
	generation := uint64(1)
	if previous != nil {
		generation = previous.generation + 1
	}
	snapshot := &configSnapshot{
		generation: generation,
		signature:  signature,
		globalURL:  globalURL,
		rules:      cloneRules(rules),
		pools:      make(map[string]runtimePool, len(pools)),
		health:     cloneProxyHealthCheckConfig(healthConfig),
	}
	for _, poolConfig := range pools {
		pool := runtimePool{
			config: poolConfig,
			byID:   make(map[string]runtimeEntry, len(poolConfig.Entries)),
		}
		pool.config.Entries = append([]internalconfig.ProxyPoolEntryConfig(nil), poolConfig.Entries...)
		for _, entryConfig := range poolConfig.Entries {
			ports, errPorts := proxyutil.ParsePortSet(entryConfig.Ports)
			if errPorts != nil {
				return fmt.Errorf("proxy pool %s entry %s: %w", poolConfig.Name, entryConfig.ID, errPorts)
			}
			entry := runtimeEntry{config: entryConfig, ports: ports}
			pool.entries = append(pool.entries, entry)
			pool.byID[strings.ToLower(entryConfig.ID)] = entry
		}
		snapshot.pools[strings.ToLower(poolConfig.Name)] = pool
	}
	if !renamePool {
		oldPoolName, newPoolName, renamePool = inferredPoolRename(previous, snapshot)
	}
	if renamePool {
		if errRename := m.renamePoolBindingsLocked(snapshot, oldPoolName, newPoolName); errRename != nil {
			return errRename
		}
	}
	if m.regions != nil {
		if err := m.regions.UpdateConfig(cfg.EffectiveProxyIP()); err != nil {
			return err
		}
	}
	regionSnapshot := *cfg
	m.regionConfig.Store(&regionSnapshot)
	m.config.Store(snapshot)
	if m.exits != nil {
		m.exits.configure(snapshot)
	}
	m.rebaseCompatibleHealth(previous, snapshot)
	m.admission.resize(healthConfig.Concurrency)
	m.reconcilePoolRounds(snapshot)
	m.wakeHealthLoop()
	return nil
}

func (m *Manager) rebaseCompatibleHealth(previous, next *configSnapshot) {
	if m == nil || previous == nil || next == nil || previous.generation == next.generation {
		return
	}
	m.mu.Lock()
	for _, binding := range m.bindings {
		health, exists := m.health[binding.ID]
		if !exists || health.Generation != previous.generation {
			continue
		}
		previousURL, previousValid := m.bindingURL(previous, binding)
		nextURL, nextValid := m.bindingURL(next, binding)
		if !previousValid || !nextValid || previousURL != nextURL {
			delete(m.health, binding.ID)
			continue
		}
		health.Generation = next.generation
		m.health[binding.ID] = health
	}
	m.mu.Unlock()
}

func inferredPoolRename(previous, next *configSnapshot) (string, string, bool) {
	if previous == nil || next == nil {
		return "", "", false
	}
	var removed, added *runtimePool
	for name, pool := range previous.pools {
		if _, exists := next.pools[name]; exists {
			continue
		}
		if removed != nil {
			return "", "", false
		}
		poolCopy := pool
		removed = &poolCopy
	}
	for name, pool := range next.pools {
		if _, exists := previous.pools[name]; exists {
			continue
		}
		if added != nil {
			return "", "", false
		}
		poolCopy := pool
		added = &poolCopy
	}
	if removed == nil || added == nil {
		return "", "", false
	}
	removedConfig := removed.config
	addedConfig := added.config
	removedConfig.Name = ""
	addedConfig.Name = ""
	if !reflect.DeepEqual(removedConfig, addedConfig) {
		return "", "", false
	}
	return removed.config.Name, added.config.Name, true
}

// renamePoolBindingsLocked expects configMu to be write-locked.
func (m *Manager) renamePoolBindingsLocked(snapshot *configSnapshot, oldName, newName string) error {
	m.persistMu.Lock()
	defer m.persistMu.Unlock()

	m.mu.RLock()
	next := cloneBindings(m.bindings)
	m.mu.RUnlock()
	migratedIDs := make([]string, 0)
	for authID, binding := range next {
		if !strings.EqualFold(strings.TrimSpace(binding.Pool), oldName) {
			continue
		}
		candidate := cloneBinding(binding)
		candidate.Pool = newName
		if _, valid := m.bindingURL(snapshot, candidate); !valid {
			continue
		}
		next[authID] = candidate
		migratedIDs = append(migratedIDs, candidate.ID)
	}
	if len(migratedIDs) == 0 {
		return nil
	}
	if errPersist := m.persistBindings(next); errPersist != nil {
		return errPersist
	}
	m.mu.Lock()
	m.bindings = next
	for _, bindingID := range migratedIDs {
		delete(m.health, bindingID)
	}
	m.mu.Unlock()
	return nil
}

func proxyConfigurationSignature(globalURL string, pools []internalconfig.ProxyPoolConfig, rules []internalconfig.ProxyRuleConfig, health internalconfig.ProxyHealthCheckConfig) (string, error) {
	payload, errMarshal := json.Marshal(struct {
		GlobalURL string                                `json:"global_url"`
		Pools     []internalconfig.ProxyPoolConfig      `json:"pools"`
		Rules     []internalconfig.ProxyRuleConfig      `json:"rules"`
		Health    internalconfig.ProxyHealthCheckConfig `json:"health"`
	}{
		GlobalURL: globalURL,
		Pools:     pools,
		Rules:     rules,
		Health:    health,
	})
	if errMarshal != nil {
		return "", fmt.Errorf("encode proxy configuration signature: %w", errMarshal)
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

func cloneProxyHealthCheckConfig(config internalconfig.ProxyHealthCheckConfig) internalconfig.ProxyHealthCheckConfig {
	config.Endpoints = append([]internalconfig.ProxyHealthCheckEndpointConfig(nil), config.Endpoints...)
	return config
}

func (m *Manager) wakeHealthLoop() {
	if m == nil || m.wake == nil {
		return
	}
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func cloneRules(rules []internalconfig.ProxyRuleConfig) []internalconfig.ProxyRuleConfig {
	out := make([]internalconfig.ProxyRuleConfig, len(rules))
	for index := range rules {
		out[index] = rules[index]
		out[index].Targets = append([]internalconfig.ProxyRuleTargetConfig(nil), rules[index].Targets...)
		out[index].Providers = append([]string(nil), rules[index].Providers...)
		out[index].Priorities = append([]int(nil), rules[index].Priorities...)
	}
	return out
}

func (m *Manager) snapshot() *configSnapshot {
	if m == nil {
		return nil
	}
	return m.config.Load()
}

func authPriority(auth *coreauth.Auth) int {
	if auth == nil || auth.Attributes == nil {
		return 0
	}
	priority, errParse := strconv.Atoi(strings.TrimSpace(auth.Attributes["priority"]))
	if errParse != nil {
		return 0
	}
	return priority
}
