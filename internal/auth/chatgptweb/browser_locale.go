package chatgptweb

import (
	"context"
	"fmt"
	"sync"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

type browserRegionFlowKey struct{}
type browserRegionFlow struct {
	mu       sync.Mutex
	snapshot *BrowserRegionSnapshot
}

func withBrowserRegionFlow(ctx context.Context) context.Context {
	return context.WithValue(ctx, browserRegionFlowKey{}, &browserRegionFlow{})
}
func (service *Service) prepareBrowserRegionClient(ctx context.Context, client *Client) error {
	if service.options.ResolveBrowserRegion == nil {
		return nil
	}
	if flow, _ := ctx.Value(browserRegionFlowKey{}).(*browserRegionFlow); flow != nil {
		flow.mu.Lock()
		defer flow.mu.Unlock()
		if flow.snapshot == nil {
			value := service.options.ResolveBrowserRegion(ctx, client.ProxyURL(), client.Persona())
			flow.snapshot = &value
		}
		return client.SetBrowserRegion(*flow.snapshot)
	}
	return client.SetBrowserRegion(service.options.ResolveBrowserRegion(ctx, client.ProxyURL(), client.Persona()))
}

func (client *Client) SetBrowserRegion(snapshot BrowserRegionSnapshot) error {
	// An empty locale pins the credential fallback without changing its encoding.
	locale := &BrowserLocale{}
	if snapshot.OverrideLanguage {
		value, err := (BrowserLocale{Language: snapshot.Language}).Normalized()
		if err != nil {
			return err
		}
		locale = &value
	}
	if err := client.SetBrowserTimezone(BrowserTimezone{Name: snapshot.Timezone, OffsetMinutes: snapshot.OffsetMinutes}); err != nil {
		return err
	}
	if !client.browserLocale.CompareAndSwap(nil, locale) {
		if previous := client.browserLocale.Load(); previous == nil || *previous != *locale {
			return fmt.Errorf("browser locale is already pinned")
		}
	}
	return nil
}
func (client *Client) BrowserLocale() *BrowserLocale {
	if client != nil {
		if locale := client.browserLocale.Load(); locale != nil && locale.Language != "" {
			copy := *locale
			return &copy
		}
	}
	return nil
}
func (environment ConversationTurnstileEnvironment) browserLanguage() (string, []string) {
	if environment.Locale != nil {
		return environment.Locale.Language, environment.Locale.Languages()
	}
	persona := browserprofile.CanonicalPersona(environment.Persona)
	return persona.Language, browserprofile.NavigatorLanguages(persona)
}
