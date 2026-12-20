package executor

import "testing"

func TestCodexWebsocketRouteChanges(t *testing.T) {
	current := codexWSRoute{authID: "a", instance: "instance-a", proxy: "direct", url: "wss://example.test", model: "main"}
	for _, tc := range []struct {
		name   string
		change func(*codexWSRoute)
		reason string
	}{
		{"credential", func(route *codexWSRoute) { route.authID = "b" }, "auth_changed"},
		{"instance", func(route *codexWSRoute) { route.instance = "b" }, "auth_changed"},
		{"pool", func(route *codexWSRoute) { route.proxyBinding = "pool" }, "auth_changed"},
		{"proxy", func(route *codexWSRoute) { route.proxy = "other" }, "auth_changed"},
		{"url", func(route *codexWSRoute) { route.url += "/other" }, "auth_changed"},
		{"managed", func(route *codexWSRoute) { route.managedModel = "pinned" }, "managed_state_model_changed"},
		{"model", func(route *codexWSRoute) { route.model = "other" }, "request_scope_changed"},
		{"empty_model", func(route *codexWSRoute) { route.model = "" }, ""},
		{"scope", func(route *codexWSRoute) { route.scope[2] = 1 }, "request_scope_changed"},
		{"identity", func(route *codexWSRoute) { route.identity[3] = 1 }, "request_scope_changed"},
		{"cache", func(route *codexWSRoute) { route.cacheSession[4] = 1 }, "cache_session_changed"},
		{"compatible", func(route *codexWSRoute) { route.software.Version = "new" }, ""},
		{"version", func(route *codexWSRoute) { route.enforceSoftware = true; route.software.Version = "new" }, "software_version"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wanted := current
			tc.change(&wanted)
			if got := wanted.changeReason(&current, false); got != tc.reason {
				t.Fatalf("change = %q, want %q", got, tc.reason)
			}
		})
	}
	if current.changeReason(&current, true) != "managed_state_model_changed" {
		t.Fatal("rejected state did not force a fresh handshake")
	}
}
