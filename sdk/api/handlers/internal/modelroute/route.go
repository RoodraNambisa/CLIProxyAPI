// Package modelroute resolves the same model names for HTTP admission and
// WebSocket continuation. It performs no credential selection or I/O.
package modelroute

import (
	"errors"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
)

type Catalog interface {
	GetFirstAvailableModel(handler string) (string, error)
	GetModelCatalogForClients(handler string, clients, providers []string) registry.ModelCatalogSnapshot
	ClientUsesRealtime(client, model string) bool
	GetRoutingModelProviders(model string) []string
}

type Route struct {
	Name    string
	Base    string
	catalog Catalog
}

// Resolve keeps the caller's suffix intact. Auto on a diagnostic credential
// never falls back to models belonging to another credential.
func Resolve(catalog Catalog, requested, targetID string) (Route, error) {
	parsed := thinking.ParseSuffix(requested)
	name := requested
	if parsed.ModelName == "auto" {
		if targetID != "" {
			name = firstForClient(catalog, targetID)
			if name == "" {
				return Route{}, errors.New("selected credential has no registered models for auto; specify a model explicitly")
			}
		} else if first, err := catalog.GetFirstAvailableModel(""); err == nil {
			name = first
		} else {
			// Preserve explicitly registered auto aliases on unavailable catalogs.
			name = parsed.ModelName
		}
		if parsed.HasSuffix {
			name += "(" + parsed.RawSuffix + ")"
		}
		parsed = thinking.ParseSuffix(name)
	}
	return Route{Name: name, Base: strings.TrimSpace(parsed.ModelName), catalog: catalog}, nil
}

func firstForClient(catalog Catalog, id string) string {
	snapshot := catalog.GetModelCatalogForClients("openai", []string{id}, nil)
	var newest *registry.ModelInfo
	for _, info := range snapshot.Metadata {
		if info == nil || catalog.ClientUsesRealtime(id, info.ID) {
			continue
		}
		if newest == nil || info.Created > newest.Created || info.Created == newest.Created && info.ID < newest.ID {
			newest = info
		}
	}
	if newest == nil {
		return ""
	}
	return newest.ID
}

// Providers also handles literal registered names containing a suffix.
// The registry already returns unique provider names in routing order.
func (r Route) Providers() []string {
	providers := r.catalog.GetRoutingModelProviders(r.Base)
	if len(providers) == 0 && r.Name != r.Base {
		return r.catalog.GetRoutingModelProviders(r.Name)
	}
	return providers
}
