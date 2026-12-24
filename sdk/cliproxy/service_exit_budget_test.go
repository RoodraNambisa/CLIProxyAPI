package cliproxy

import (
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"testing"
	"time"
)

func TestServiceExitBudgetIncludesSequentialDrain(t *testing.T) {
	cfg := &config.Config{}
	s := &Service{cfg: cfg}
	if s.runExitTimeout() != 30*time.Second {
		t.Fatal("changed default proxy shutdown")
	}
	cfg.ShutdownTimeoutSeconds = 45
	if s.runExitTimeout() != 75*time.Second {
		t.Fatal("changed explicit HTTP shutdown")
	}
	cfg.SentinelSolver.Enabled = true
	cfg.SentinelSolver.DrainTimeoutSeconds = new(120)
	if got := s.runExitTimeout(); got < 165*time.Second {
		t.Fatalf("sequential drain only gets %v", got)
	}
}
