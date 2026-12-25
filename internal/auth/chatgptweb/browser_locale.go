package chatgptweb

import (
	"context"
	"fmt"
)

type browserRegionResolver func(context.Context, string, Persona) BrowserRegionSnapshot

// A single login owns one snapshot across its sequential attempts. A
// refresh or another login must resolve its own region.
type browserRegionFlow struct {
	resolve  browserRegionResolver
	snapshot *BrowserRegionSnapshot
}

func (flow *browserRegionFlow) prepare(ctx context.Context, client *Client) error {
	if flow.resolve == nil {
		return nil
	}
	if flow.snapshot == nil {
		value := flow.resolve(ctx, client.ProxyURL(), client.Persona())
		flow.snapshot = &value
	}
	return client.SetBrowserRegion(*flow.snapshot)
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
