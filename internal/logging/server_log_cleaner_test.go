package logging

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestServerLogCleanerCapacityAndStop(t *testing.T) {
	dir := t.TempDir()
	request := filepath.Join(dir, "v1-responses-2026-12-10T120000-deadbeef.log")
	writeRequestFixture(t, request, (1<<20)+1, time.Now())
	global := requestLogLimits.Load()
	cleaner := NewServerLogCleaner(dir)
	if cleaner == nil {
		t.Fatal("missing embedded cleaner")
	}
	defer cleaner.Stop()
	limits := &config.Config{RequestLogRetention: config.RequestLogRetention{MaxTotalSizeMB: 1}}
	cleaner.Apply(limits)
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, err := os.Stat(request)
		if os.IsNotExist(err) {
			break
		}
		if err != nil || time.Now().After(deadline) {
			t.Fatalf("request capacity cleanup: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
	cleaner.Apply(&config.Config{})
	if cleaner.stop != nil {
		t.Fatal("zero limits left a worker running")
	}
	cleaner.Apply(limits)
	cleaner.Stop()
	cleaner.Apply(limits)
	if cleaner.stop != nil || requestLogLimits.Load() != global {
		t.Fatal("a late commit restarted retention or changed process-wide limits")
	}
}
