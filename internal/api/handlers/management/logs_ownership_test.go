package management

import (
	"context"
	"net/http"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestDiskLogsCursorBelongsToOneService(t *testing.T) {
	owner, dir := diskTestHandler(t)
	peer, _ := diskTestHandler(t)
	peer.SetLogDirectory(dir)
	cursor := diskJSON(t, owner.Logs().GetLogs, "/", "").Get("cursor").String()
	path := "/?cursor=" + cursor
	if cursor == "" || diskCall(t, owner.Logs().GetLogs, path, "").Code != http.StatusOK {
		t.Fatal("invalid owner cursor")
	}
	if got := diskCall(t, peer.Logs().GetLogs, path, "").Code; got != http.StatusBadRequest {
		t.Fatalf("peer accepted a cursor issued by another service, status %d", got)
	}
}

func TestDiskLogsStopReleasesOnlyOwnedPreviews(t *testing.T) {
	owner, dir := diskTestHandler(t)
	peer, _ := diskTestHandler(t)
	peer.SetLogDirectory(dir)
	first := &storedPreview{clean: []byte("first")}
	second := &storedPreview{clean: []byte("second")}
	owner.logs.previews.put("id", first)
	peer.logs.previews.put("id", second)
	if owner.logs.previews.get("id") != first || peer.logs.previews.get("id") != second {
		t.Fatal("shared open previews")
	}
	if err := owner.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	owner.logs.previews.put("id", first)
	if owner.logs.previews.get("id") != nil || peer.logs.previews.get("id") != second {
		t.Fatal("closed previews retained data or peer was cleared")
	}
}

func TestDiskLogsStatusUsesSingleSnapshot(t *testing.T) {
	h, _ := diskTestHandler(t)
	routes := h.Logs()
	calls := 0
	routes.currentConfig = func() *config.Config {
		calls++
		if calls > 1 {
			t.Fatal("status reread settings after loading the index")
		}
		return h.currentConfig()
	}
	diskJSON(t, routes.GetLogsStatus, "/", "")
	if calls != 1 {
		t.Fatal("missing status snapshot")
	}
}
