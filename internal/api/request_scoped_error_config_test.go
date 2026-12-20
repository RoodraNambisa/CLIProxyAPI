package api

import (
	"reflect"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestRequestScopedErrorConfigRejectsServerSideEffects(t *testing.T) {
	server := newTestServer(t)
	before := cloneReloadBaseline(t, server)
	requested, err := config.Clone(server.currentConfig())
	if err != nil {
		t.Fatal(err)
	}
	requested.CodexKey = []config.CodexKey{{APIKey: "test", BaseURL: "https://example.test", RequestScopedErrors: []config.RequestScopedErrorRule{{Status: 400, Match: []string{"fixture"}, Action: "invalid"}}}}
	requested.RequestLog = !requested.RequestLog
	toggles := 0
	server.loggerToggle = func(bool) { toggles++ }
	if err := server.UpdateClients(requested); err == nil {
		t.Fatal("server accepted invalid rules")
	}
	if toggles != 0 || !reflect.DeepEqual(server.reloadBaseline, before) {
		t.Fatal("invalid rules changed server state")
	}
}
