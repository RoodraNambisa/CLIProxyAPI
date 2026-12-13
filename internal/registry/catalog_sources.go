package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	log "github.com/sirupsen/logrus"
)

// CatalogSources can use HTTPS, HTTP or absolute regular-file paths.
type CatalogSources struct {
	Devin   string `json:"devin-catalog,omitempty" yaml:"devin-catalog,omitempty"`
	Catalog string `json:"catalog,omitempty" yaml:"catalog,omitempty"`
	Codex   string `json:"codex-catalog,omitempty" yaml:"codex-catalog,omitempty"`
}

func (s CatalogSources) Validate() error {
	for _, v := range []string{s.Catalog, s.Codex, s.Devin} {
		v = strings.TrimSpace(v)
		if v == "" || filepath.IsAbs(v) {
			continue
		}
		u, err := url.Parse(v)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
			return errors.New("models: expected an absolute file path or HTTP(S) catalog URL without credentials")
		}
	}
	return nil
}

type CatalogStatus struct {
	AttemptedAt *time.Time `json:"attempted_at,omitempty"`
	UpdatedAt   *time.Time `json:"updated_at,omitempty"`
	Source      string     `json:"source"`
	Running     bool       `json:"running"`
	Changed     bool       `json:"changed"`
	Providers   []string   `json:"changed_providers,omitempty"`
	Error       string     `json:"error,omitempty"`
}

const (
	ordinaryCatalog = iota
	clientCatalog
	devinCatalog
	catalogCount
)

var catalogNames = [catalogCount]string{"catalog", "codex-catalog", "devin-catalog"}

type catalogController struct {
	sync.Mutex
	sources CatalogSources
	proxy   string
	local   bool
	epoch   uint64
	worker  context.Context
	states  [catalogCount]CatalogStatus
	pending [catalogCount]bool
}

var modelCatalogs catalogController

func ConfigureModelCatalogs(s CatalogSources, proxy string, local bool) {
	modelCatalogs.Lock()
	modelCatalogs.local = local
	modelCatalogs.sources = s
	modelCatalogs.proxy = proxy
	modelCatalogs.epoch++
	modelCatalogs.Unlock()
}

// ReloadModelCatalogs coalesces simultaneous source changes while a read is in flight.
func ReloadModelCatalogs(s CatalogSources, proxy string) {
	m := &modelCatalogs
	m.Lock()
	if m.worker == nil || m.sources == s && m.proxy == proxy {
		m.Unlock()
		return
	}
	oldDevin := m.sources.Devin
	m.sources = s
	m.proxy = proxy
	m.epoch++
	ctx := m.worker
	if strings.TrimSpace(s.Devin) != "" {
		EnableDevinDiscovery()
	}
	for i := range m.states {
		if i == devinCatalog && oldDevin == "" && !devinDiscoveryEnabled() && !m.states[i].Running {
			continue
		}
		if m.states[i].Running {
			m.pending[i] = true
			continue
		}
		go m.refresh(ctx, i, "source update")
	}
	m.Unlock()
}

func (m *catalogController) targets(index int) ([]string, string) {
	source, defaults := m.sources.Catalog, modelsURLs
	if index == devinCatalog {
		source, defaults = m.sources.Devin, devinModelsURLs
	} else if index == clientCatalog {
		source, defaults = m.sources.Codex, codexClientModelsURLs
	}
	if source = strings.TrimSpace(source); source != "" {
		if filepath.IsAbs(source) {
			return []string{source}, "file"
		}
		return []string{source}, "url"
	}
	if m.local {
		return nil, "embedded"
	}
	return defaults, "default"
}

func ModelCatalogStatus() map[string]CatalogStatus {
	m := &modelCatalogs
	m.Lock()
	defer m.Unlock()
	result := make(map[string]CatalogStatus, catalogCount)
	for i, name := range catalogNames {
		state := m.states[i]
		_, state.Source = m.targets(i)
		result[name] = state
	}
	return result
}

func RefreshModelCatalogs(ctx context.Context, which string) {
	var wg sync.WaitGroup
	for i, name := range catalogNames {
		if which != "" && name != which {
			continue
		}
		wg.Add(1)
		go func() { defer wg.Done(); modelCatalogs.refresh(ctx, i, "manual refresh") }()
	}
	wg.Wait()
}

func (m *catalogController) refresh(ctx context.Context, index int, label string) {
	m.Lock()
	if m.states[index].Running || ctx.Err() != nil {
		m.Unlock()
		return
	}
	m.states[index].Running = true
	m.Unlock()
	for {
		m.Lock()
		sources, kind := m.targets(index)
		epoch, proxy := m.epoch, m.proxy
		m.pending[index] = false
		m.Unlock()
		var parsed *staticModelsJSON
		var client []byte
		var devinModels []*ModelInfo
		var err error
		for _, src := range sources {
			if index == devinCatalog {
				client, devinModels, err = readDevinCatalog(ctx, src, proxy)
			} else {
				parsed, client, err = readCatalog(ctx, src, proxy, index, kind)
			}
			if err == nil || ctx.Err() != nil {
				break
			}
		}
		if len(sources) == 0 {
			if index == devinCatalog {
				client = embeddedDevinModelsJSON
				devinModels, err = ValidateDevinModelsJSON(client)
			} else if index == clientCatalog {
				client, err = prepareCodexClientModels(codexClientModelsJSON)
			} else {
				parsed, err = parseOrdinaryCatalog(embeddedModelsJSON)
			}
		}
		m.Lock()
		if m.pending[index] && m.worker != nil && m.worker.Err() == nil {
			ctx = m.worker
			m.Unlock()
			continue
		}
		status := &m.states[index]
		status.Running = false
		if epoch != m.epoch || ctx.Err() != nil {
			m.Unlock()
			return
		}
		now := time.Now().UTC()
		status.AttemptedAt = &now
		status.Source = kind
		status.Changed = false
		status.Providers = nil
		status.Error = ""
		if err != nil {
			status.Error = err.Error()
			m.Unlock()
			log.Warnf("%s: %s catalog refresh failed, keeping last valid data: %v", label, kind, err)
			return
		}
		if index == devinCatalog {
			status.Changed = publishDevinCatalog(client, devinModels)
			if status.Changed {
				status.Providers = []string{"devin"}
			}
		} else if index == clientCatalog {
			status.Changed = codexClientCatalogStore.publish(client)
		} else {
			status.Providers = detectChangedProviders(getModels(), parsed)
			status.Changed = len(status.Providers) > 0
			modelsCatalogStore.mu.Lock()
			modelsCatalogStore.data = parsed
			modelsCatalogStore.mu.Unlock()
		}
		status.UpdatedAt = &now
		changed := status.Providers
		m.Unlock()
		if len(changed) > 0 {
			notifyModelRefresh(changed)
		}
		return
	}
}

func parseOrdinaryCatalog(data []byte) (*staticModelsJSON, error) {
	var parsed staticModelsJSON
	if err := json.Unmarshal(data, &parsed); err != nil {
		return nil, errors.New("invalid model directory JSON")
	}
	if err := validateModelsCatalog(&parsed); err != nil {
		return nil, fmt.Errorf("model catalog validation failed: %w", err)
	}
	return &parsed, nil
}

func readCatalog(ctx context.Context, source, proxy string, index int, kind string) (*staticModelsJSON, []byte, error) {
	raw, err := readCatalogBytes(ctx, source, proxy)
	if err != nil {
		return nil, nil, err
	}
	if index == clientCatalog {
		prepared, err := prepareCodexClientModels(raw)
		if err != nil {
			return nil, nil, fmt.Errorf("Codex catalog validation failed: %w", err)
		}
		return nil, prepared, nil
	}
	parsed, err := parseOrdinaryCatalog(raw)
	if err == nil && kind == "default" {
		fillDefaultCodexCapabilities(parsed, raw)
	}
	return parsed, nil, err
}

// The public catalog may lag the bundled Codex client template. Fill only
// missing declarations on stock tiers, never an explicit false or a custom source.
func fillDefaultCodexCapabilities(catalog *staticModelsJSON, raw []byte) {
	// Decode presence with the same field matching rules as the model catalog.
	type declaration struct {
		Update json.RawMessage `json:"support_configuration_update"`
	}
	var fields struct {
		Team []declaration `json:"codex-team"`
		Plus []declaration `json:"codex-plus"`
		Pro  []declaration `json:"codex-pro"`
	}
	loaded := false
	for _, tier := range []struct {
		models       []*ModelInfo
		declarations *[]declaration
	}{
		{catalog.CodexTeam, &fields.Team},
		{catalog.CodexPlus, &fields.Plus},
		{catalog.CodexPro, &fields.Pro},
	} {
		for i, model := range tier.models {
			if model.ID != "gpt-6.3-astra" || model.SupportConfigurationUpdate {
				continue
			}
			if !loaded {
				if err := json.Unmarshal(raw, &fields); err != nil {
					return
				}
				loaded = true
			}
			declarations := *tier.declarations
			model.SupportConfigurationUpdate = i < len(declarations) && len(declarations[i].Update) == 0
		}
	}
}

func readDevinCatalog(ctx context.Context, source, proxy string) ([]byte, []*ModelInfo, error) {
	raw, err := readCatalogBytes(ctx, source, proxy)
	if err != nil {
		return nil, nil, err
	}
	items, err := ValidateDevinModelsJSON(raw)
	if err != nil {
		return nil, nil, errors.New("invalid Devin catalog")
	}
	return raw, items, nil
}

func readCatalogBytes(ctx context.Context, source, proxy string) ([]byte, error) {
	var reader io.ReadCloser
	if filepath.IsAbs(source) {
		fi, err := os.Stat(source)
		if err != nil || !fi.Mode().IsRegular() {
			return nil, errors.New("catalog file missing or not a regular file")
		}
		f, err := os.Open(source)
		if err != nil {
			return nil, errors.New("cannot open catalog file")
		}
		reader = f
	} else {
		reqCtx, cancel := context.WithTimeout(ctx, modelsFetchTimeout)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, source, nil)
		if err != nil {
			return nil, errors.New("invalid catalog URL")
		}
		client := &http.Client{}
		if proxy != "" {
			tr, _, err := proxyutil.BuildHTTPTransport(proxy)
			if err != nil {
				return nil, errors.New("cannot configure catalog proxy")
			}
			if tr != nil {
				client.Transport = tr
				defer tr.CloseIdleConnections()
			}
		}
		response, err := client.Do(req)
		if err != nil {
			if reqCtx.Err() != nil {
				return nil, reqCtx.Err()
			}
			return nil, errors.New("catalog HTTP request failed")
		}
		if response.StatusCode != http.StatusOK {
			_ = response.Body.Close()
			return nil, fmt.Errorf("catalog HTTP %d", response.StatusCode)
		}
		reader = response.Body
	}
	defer reader.Close()
	raw, err := io.ReadAll(io.LimitReader(reader, maxModelsCatalogBytes+1))
	if err != nil {
		return nil, errors.New("cannot read catalog")
	}
	if len(raw) > maxModelsCatalogBytes {
		return nil, errors.New("catalog exceeds 8 MiB")
	}
	return raw, nil
}
