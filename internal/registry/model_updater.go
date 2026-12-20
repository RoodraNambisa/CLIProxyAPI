package registry

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	modelsFetchTimeout    = 30 * time.Second
	modelsRefreshInterval = 3 * time.Hour
)

var modelsURLs = []string{
	"https://raw.githubusercontent.com/router-for-me/models/refs/heads/main/models.json",
	"https://models.router-for.me/models.json",
}

var codexClientModelsURLs = []string{
	"https://raw.githubusercontent.com/router-for-me/models/refs/heads/main/codex_client_models.json",
	"https://models.router-for.me/codex_client_models.json",
}

//go:embed models/models.json
var embeddedModelsJSON []byte

// One lock publishes the client templates and their effective plan capabilities.
type modelStore struct {
	mu            sync.RWMutex
	data          *staticModelsJSON
	codex         codexClientCatalog
	codexRevision uint64
}

var modelsCatalogStore = &modelStore{}

var updaterOnce sync.Once

// ModelRefreshCallback is invoked when startup or periodic model refresh detects changes.
// changedProviders contains the provider names whose model definitions changed.
type ModelRefreshCallback func(changedProviders []string)

var (
	refreshCallbackMu     sync.Mutex
	refreshDispatchMu     sync.Mutex
	refreshCallback       ModelRefreshCallback
	pendingRefreshChanges []string
)

// SetModelRefreshCallback registers a callback that is invoked when startup or
// periodic model refresh detects changes. Only one callback is supported;
// subsequent calls replace the previous callback.
func SetModelRefreshCallback(cb ModelRefreshCallback) {
	refreshCallbackMu.Lock()
	refreshCallback = cb
	var pending []string
	if cb != nil && len(pendingRefreshChanges) > 0 {
		pending = append([]string(nil), pendingRefreshChanges...)
		pendingRefreshChanges = nil
	}
	refreshCallbackMu.Unlock()

	if cb != nil && len(pending) > 0 {
		dispatchModelRefresh(cb, pending)
	}
}

func init() {
	// Load embedded data as fallback on startup.
	if err := loadModelsFromBytes(embeddedModelsJSON, "embed"); err != nil {
		panic(fmt.Sprintf("registry: failed to parse embedded models.json: %v", err))
	}
	// Older remote sources can omit these providers. Retain only their
	// immutable slices, from the same revision as the ordinary catalog.
	bundled := getModels()
	optionalModels = staticModelsJSON{GoogleUltra: bundled.GoogleUltra, Copilot: bundled.Copilot, Meta: bundled.Meta}
}

// StartModelsUpdater starts a background updater that fetches models
// immediately on startup and then refreshes the model catalog every 3 hours.
// Safe to call multiple times; only one updater will run.
func StartModelsUpdater(ctx context.Context) {
	updaterOnce.Do(func() {
		modelCatalogs.Lock()
		modelCatalogs.worker = ctx
		modelCatalogs.Unlock()
		go runModelsUpdater(ctx)
	})
}

func runModelsUpdater(ctx context.Context) {
	ticker := time.NewTicker(modelsRefreshInterval)
	defer ticker.Stop()
	log.Infof("periodic model refresh started (interval=%s)", modelsRefreshInterval)
	runModelCatalogRefreshLoop(ctx, ticker.C, tryRefreshModels, tryRefreshCodexClientModels)
}

func runModelCatalogRefreshLoop(ctx context.Context, ticks <-chan time.Time, ordinary, codex func(context.Context, string)) {
	completed := make(chan int, 2)
	refreshers := []func(context.Context, string){ordinary, codex}
	running := [2]bool{}
	var pending sync.WaitGroup
	defer pending.Wait()
	start := func(label string) {
		for i, refresh := range refreshers {
			if running[i] || ctx.Err() != nil {
				continue
			}
			running[i] = true
			pending.Add(1)
			go func(index int, fetch func(context.Context, string)) {
				defer pending.Done()
				fetch(ctx, label)
				completed <- index
			}(i, refresh)
		}
	}
	start("startup model refresh")
	for {
		select {
		case <-ctx.Done():
			return
		case index := <-completed:
			running[index] = false
		case <-ticks:
			start("periodic model refresh")
		}
	}
}

func tryRefreshCodexClientModels(ctx context.Context, label string) {
	modelCatalogs.refresh(ctx, clientCatalog, label)
}
func tryRefreshModels(ctx context.Context, label string) {
	modelCatalogs.refresh(ctx, ordinaryCatalog, label)
}

// fetchModelsFromRemote is retained for callers requesting the stock public catalog.
func fetchModelsFromRemote(ctx context.Context) (*staticModelsJSON, string) {
	for _, source := range modelsURLs {
		parsed, _, err := readCatalog(ctx, source, "", ordinaryCatalog, "default")
		if err == nil {
			return parsed, source
		}
	}
	return nil, ""
}

// detectChangedProviders compares two model catalogs and returns provider names
// whose model definitions differ. Gemini changes affect both Gemini protocols,
// while Codex tiers (free/team/plus/pro) are grouped under one "codex" provider.
func detectChangedProviders(oldData, newData *staticModelsJSON) []string {
	if oldData == nil || newData == nil {
		return nil
	}

	type section struct {
		provider string
		oldList  []*ModelInfo
		newList  []*ModelInfo
	}

	sections := []section{
		{"claude", oldData.Claude, newData.Claude},
		{"google-ultra", oldData.ultraModels(), newData.ultraModels()},
		{"gemini", oldData.Gemini, newData.Gemini},
		{"gemini-interactions", oldData.Gemini, newData.Gemini},
		{"vertex", oldData.Vertex, newData.Vertex},
		{"aistudio", oldData.AIStudio, newData.AIStudio},
		{"codex", oldData.CodexFree, newData.CodexFree},
		{"codex", oldData.CodexTeam, newData.CodexTeam},
		{"codex", oldData.CodexPlus, newData.CodexPlus},
		{"codex", oldData.CodexPro, newData.CodexPro},
		{"copilot", oldData.copilotModels(), newData.copilotModels()},
		{"kimi", oldData.Kimi, newData.Kimi},
		{"antigravity", oldData.Antigravity, newData.Antigravity},
		{"meta", oldData.metaModels(), newData.metaModels()},
		{"xai", oldData.XAI, newData.XAI},
	}

	seen := make(map[string]bool, len(sections))
	var changed []string
	for _, s := range sections {
		if seen[s.provider] {
			continue
		}
		legacyChanged := oldData.custom != newData.custom && len(retiredModels()[s.provider]) != 0
		if legacyChanged || modelSectionChanged(s.oldList, s.newList) {
			changed = append(changed, s.provider)
			seen[s.provider] = true
		}
	}
	return changed
}

// modelSectionChanged reports whether two model slices differ.
func modelSectionChanged(a, b []*ModelInfo) bool {
	if len(a) != len(b) {
		return true
	}
	if len(a) == 0 {
		return false
	}
	aj, err1 := json.Marshal(a)
	bj, err2 := json.Marshal(b)
	if err1 != nil || err2 != nil {
		return true
	}
	return string(aj) != string(bj)
}

func notifyModelRefresh(changedProviders []string) {
	if len(changedProviders) == 0 {
		return
	}

	refreshCallbackMu.Lock()
	cb := refreshCallback
	if cb == nil {
		pendingRefreshChanges = mergeProviderNames(pendingRefreshChanges, changedProviders)
		refreshCallbackMu.Unlock()
		return
	}
	refreshCallbackMu.Unlock()
	dispatchModelRefresh(cb, changedProviders)
}

// Catalogs can finish concurrently. An older registration must never finish
// after a newer one. Run callbacks outside the catalog and subscription locks.
func dispatchModelRefresh(cb ModelRefreshCallback, providers []string) {
	refreshDispatchMu.Lock()
	defer refreshDispatchMu.Unlock()
	cb(providers)
}

func mergeProviderNames(existing, incoming []string) []string {
	if len(incoming) == 0 {
		return existing
	}
	seen := make(map[string]struct{}, len(existing)+len(incoming))
	merged := make([]string, 0, len(existing)+len(incoming))
	for _, provider := range existing {
		name := strings.ToLower(strings.TrimSpace(provider))
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		merged = append(merged, name)
	}
	for _, provider := range incoming {
		name := strings.ToLower(strings.TrimSpace(provider))
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		merged = append(merged, name)
	}
	return merged
}

func loadModelsFromBytes(data []byte, source string) error {
	parsed, err := parseOrdinaryCatalog(data, "embedded")
	if err != nil {
		return fmt.Errorf("%s: %w", source, err)
	}
	modelsCatalogStore.publishModels(parsed)
	return nil
}

func (s *modelStore) publishModels(parsed *staticModelsJSON) []string {
	next := *parsed
	s.mu.Lock()
	old := s.data
	// A client refresh may have completed while the ordinary catalog was read.
	next.ApplyCodexEffortUpdates(s.codex.index)
	s.data = &next
	s.mu.Unlock()
	return detectChangedProviders(old, &next)
}

func getModels() *staticModelsJSON {
	modelsCatalogStore.mu.RLock()
	defer modelsCatalogStore.mu.RUnlock()
	return modelsCatalogStore.data
}

func validateModelsCatalog(data *staticModelsJSON) error {
	if data == nil {
		return fmt.Errorf("catalog is nil")
	}

	requiredSections := []struct {
		name   string
		models []*ModelInfo
	}{
		{name: "claude", models: data.Claude},
		{name: "gemini", models: data.Gemini},
		{name: "vertex", models: data.Vertex},
		{name: "aistudio", models: data.AIStudio},
		{name: "codex-free", models: data.CodexFree},
		{name: "codex-team", models: data.CodexTeam},
		{name: "codex-plus", models: data.CodexPlus},
		{name: "codex-pro", models: data.CodexPro},
		{name: "kimi", models: data.Kimi},
		{name: "antigravity", models: data.Antigravity},
		{name: "xai", models: data.XAI},
	}

	if len(data.GoogleUltra) > 0 {
		if err := validateModelSection("google-ultra", data.GoogleUltra); err != nil {
			return err
		}
	}
	if len(data.Copilot) > 0 {
		if err := validateModelSection("copilot", data.Copilot); err != nil {
			return err
		}
	}
	if len(data.Meta) > 0 {
		if err := validateModelSection("meta", data.Meta); err != nil {
			return err
		}
	}
	for _, section := range requiredSections {
		if err := validateModelSection(section.name, section.models); err != nil {
			return err
		}
	}
	return nil
}

func validateModelSection(section string, models []*ModelInfo) error {
	if len(models) == 0 {
		return fmt.Errorf("%s section is empty", section)
	}

	seen := make(map[string]struct{}, len(models))
	for i, model := range models {
		if model == nil {
			return fmt.Errorf("%s[%d] is null", section, i)
		}
		modelID := strings.TrimSpace(model.ID)
		if modelID == "" {
			return fmt.Errorf("%s[%d] has empty id", section, i)
		}
		if _, exists := seen[modelID]; exists {
			return fmt.Errorf("%s contains duplicate model id %q", section, modelID)
		}
		seen[modelID] = struct{}{}
	}
	return nil
}
