package diff

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestRoutingCooldownStatusCodeDiff(t *testing.T) {
	oldCfg, newCfg := &config.Config{}, &config.Config{}
	newCfg.Routing.Cooldown.StatusCode = 529
	if changes := BuildConfigChangeDetails(oldCfg, newCfg); len(changes) != 1 || changes[0] != "routing.cooldown.status-code: 0 -> 529" {
		t.Fatalf("unexpected cooldown diff: %v", changes)
	}
	if changes := BuildConfigChangeDetails(newCfg, newCfg); len(changes) != 0 {
		t.Fatalf("unchanged cooldown produced a diff: %v", changes)
	}
}
