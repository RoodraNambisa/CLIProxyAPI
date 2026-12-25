package chatgptweb

import (
	"testing"
)

func TestClientTimezonePinningAndProxyClone(t *testing.T) {
	client, err := NewClient(DefaultPersona(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	zone := BrowserTimezone{Name: "Asia/Tokyo", OffsetMinutes: -540}
	if err = client.SetBrowserTimezone(zone); err != nil {
		t.Fatal(err)
	}
	if err = client.SetBrowserTimezone(zone); err != nil {
		t.Fatal("reapplying the same immutable timezone must succeed")
	}
	if err = client.SetBrowserTimezone(BrowserTimezone{Name: "UTC"}); err == nil {
		t.Fatal("in-flight client timezone was changed")
	}
	clone, err := client.CloneWithProxy("")
	if err != nil {
		t.Fatal(err)
	}
	defer clone.CloseIdleConnections()
	if got, ok := clone.BrowserTimezone(); !ok || got != zone {
		t.Fatal("proxy clone lost the pinned timezone")
	}
}

func TestClientRejectsInvalidTimezone(t *testing.T) {
	for _, zone := range []BrowserTimezone{{Name: "Invalid/Zone"}, {Name: "UTC", OffsetMinutes: 841}, {Name: "UTC", OffsetMinutes: -841}} {
		client := &Client{}
		if err := client.SetBrowserTimezone(zone); err == nil {
			t.Fatal("invalid client timezone accepted")
		}
	}
}
