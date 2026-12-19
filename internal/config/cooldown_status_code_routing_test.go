package config

import (
	"strings"
	"testing"
)

func TestRoutingCooldownStatusCodeLoad(t *testing.T) {
	for _, value := range []string{"-1", "399", "600"} {
		if _, err := ParseConfigBytes([]byte("routing:\n  cooldown:\n    status-code: " + value + "\n")); err == nil || !strings.Contains(err.Error(), "routing.cooldown.status-code") {
			t.Errorf("invalid status %s: %v", value, err)
		}
	}
	for input, want := range map[string]int{
		"routing: {}": 0, "cooldown-status-code: 518": 0,
		"routing: {cooldown: {status-code: null}}": 0,
		"routing: {cooldown: {status-code: 0}}":    0,
		"routing: {cooldown: {status-code: 400}}":  400,
		"routing: {cooldown: {status-code: 529}}":  529,
		"routing: {cooldown: {status-code: 599}}":  599,
	} {
		cfg, err := ParseConfigBytes([]byte(input))
		if err != nil {
			t.Fatal(err)
		}
		clone, errClone := Clone(cfg)
		if errClone != nil || cfg.Routing.Cooldown.StatusCode != want || clone.Routing.Cooldown.StatusCode != want {
			t.Fatalf("input %q: unexpected parsed or cloned cooldown, want %d (clone error %v)", input, want, errClone)
		}
	}
}
