package tui

import "testing"

func TestConfigTabAIStudioGatewayAuth(t *testing.T) {
	for _, test := range []struct {
		config map[string]any
		want   string
	}{
		{map[string]any{}, "false"},
		{map[string]any{"ws-auth": true}, "true"},
	} {
		fields := configTabModel{}.parseConfig(test.config)
		found := 0
		for _, field := range fields {
			if field.apiPath != "ws-auth" {
				continue
			}
			found++
			if field.label != "AI Studio WebSocket Gateway Auth" || field.kind != "bool" || field.value != test.want {
				t.Fatalf("unexpected gateway field: %+v", field)
			}
		}
		if found != 1 {
			t.Fatalf("got %d ws-auth fields, want one", found)
		}
	}
}
