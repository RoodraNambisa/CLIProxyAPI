package access

import (
	"context"
	"net/http"
	"strings"
	"sync"
)

// Provider validates credentials for incoming requests.
type Provider interface {
	Identifier() string
	Authenticate(ctx context.Context, r *http.Request) (*Result, *AuthError)
}

// Result conveys authentication outcome.
type Result struct {
	Provider  string
	Principal string
	Metadata  map[string]string
}

// MetadataAllowedProviders carries trusted comma-separated runtime provider restrictions.
const MetadataAllowedProviders = "allowed_providers"

var (
	registryMu sync.RWMutex
	registry   = make(map[string]Provider)
	order      []string
)

// RegisterProvider registers a pre-built provider instance for a given type identifier.
func RegisterProvider(typ string, provider Provider) {
	normalizedType := strings.TrimSpace(typ)
	if normalizedType == "" || provider == nil {
		return
	}

	registryMu.Lock()
	if _, exists := registry[normalizedType]; !exists {
		order = append(order, normalizedType)
	}
	registry[normalizedType] = provider
	registryMu.Unlock()
}

// UnregisterProvider removes a provider by type identifier.
func UnregisterProvider(typ string) {
	normalizedType := strings.TrimSpace(typ)
	if normalizedType == "" {
		return
	}
	registryMu.Lock()
	if _, exists := registry[normalizedType]; !exists {
		registryMu.Unlock()
		return
	}
	delete(registry, normalizedType)
	for index := range order {
		if order[index] != normalizedType {
			continue
		}
		order = append(order[:index], order[index+1:]...)
		break
	}
	registryMu.Unlock()
}

// RegisteredProviders returns the global provider instances in registration order.
func RegisteredProviders() []Provider {
	return registeredProviders(nil, false)
}

// ProvidersWithConfig returns a service-local provider chain. The configured
// provider takes the reserved config-api-key slot, or follows the extensions
// if no slot exists. A nil provider omits the reserved slot for this service.
// No configuration or request data is published to the global registry.
func ProvidersWithConfig(configured Provider) []Provider {
	return registeredProviders(configured, true)
}

func registeredProviders(configured Provider, override bool) []Provider {
	registryMu.RLock()
	defer registryMu.RUnlock()
	var providers []Provider
	if len(order) > 0 {
		providers = make([]Provider, 0, len(order)+1)
	}
	for _, typ := range order {
		provider := registry[typ]
		if override && typ == AccessProviderTypeConfigAPIKey {
			provider, configured = configured, nil
		}
		if provider != nil {
			providers = append(providers, provider)
		}
	}
	if configured != nil {
		providers = append(providers, configured)
	}
	return providers
}
