package chatgptweb

import (
	"fmt"
)

// SetBrowserTimezone pins the clock before request-owned work starts.
func (client *Client) SetBrowserTimezone(zone BrowserTimezone) error {
	if client == nil {
		return fmt.Errorf("browser client is nil")
	}
	resolved, err := zone.Normalized()
	if err != nil {
		return err
	}
	if client.browserTimezone.CompareAndSwap(nil, &resolved) {
		return nil
	}
	if previous := client.browserTimezone.Load(); previous != nil && *previous == resolved {
		return nil
	}
	return fmt.Errorf("browser timezone is already pinned")
}

func (client *Client) BrowserTimezone() (BrowserTimezone, bool) {
	if client != nil {
		if zone := client.browserTimezone.Load(); zone != nil {
			return *zone, true
		}
	}
	return BrowserTimezone{}, false
}

func (environment ConversationTurnstileEnvironment) browserTimezone() (BrowserTimezone, error) {
	return (BrowserTimezone{Name: environment.Timezone, OffsetMinutes: environment.TimezoneOffsetMinutes}).Normalized()
}
