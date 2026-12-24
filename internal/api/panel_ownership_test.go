package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestPanelSourceChangesOnlyAfterCommit(t *testing.T) {
	t.Setenv("MANAGEMENT_STATIC_PATH", t.TempDir())
	var calls atomic.Int32
	release := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "no release", http.StatusNotFound)
	}))
	defer release.Close()
	s := newTestServerWithConfig(t, func(cfg *config.Config) {
		cfg.RemoteManagement.DisableControlPanel = true
		cfg.RemoteManagement.PanelGitHubRepository = fmt.Sprintf("%s/repos/sample/panel/releases/latest", release.URL)
	})
	update := cloneReloadBaseline(t, s)
	update.RemoteManagement.DisableControlPanel = false
	commit, err := s.StageClients(update)
	if err != nil {
		t.Fatal(err)
	}
	panel := s.mgmt.PanelUpdater()
	if !panel.Update(t.Context()).Disabled || calls.Load() != 0 {
		t.Fatal("uncommitted source became active")
	}
	commit()
	if status := panel.Update(t.Context()); status.Disabled || calls.Load() != 1 {
		t.Fatal("committed source not used")
	}
	if err := s.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !panel.Update(t.Context()).Disabled || calls.Load() != 1 {
		t.Fatal("update after stop")
	}
}
