package usage

import (
	"encoding/json"
	"path/filepath"
	"testing"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageExecutionDetailRoundTrip(t *testing.T) {
	ids := core.CorrelationIDs{SessionID: "child", ParentSessionID: "root", ClientRequestID: "client"}
	stats := NewRequestStatistics()
	stats.Record(t.Context(), core.Record{
		APIKey: "fixture", Model: "alias", CorrelationIDs: ids, RequestID: "log",
		WorkMode: "persistent", RequestServiceTier: "priority", EffectiveServiceTier: "flex", ResponseServiceTier: "default", ResponseModel: "actual",
		Detail: core.Detail{ModalityTokens: core.ModalityTokens{ImageInputTokens: new(int64(0)), AudioOutputTokens: new(int64(2))}, InputTokens: 8, OutputTokens: 2, TotalTokens: 10},
	})
	for _, mode := range []string{"snapshot", "stream"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), StatisticsFileName)
			if mode == "snapshot" {
				if err := SaveSnapshotFile(path, stats.Snapshot()); err != nil {
					t.Fatal(err)
				}
			} else if _, err := RewriteRequestStatisticsWithPolicy(path, stats, PersistencePolicy{}); err != nil {
				t.Fatal(err)
			}
			restored := NewRequestStatistics()
			if loaded, _, err := RestoreRequestStatistics(path, restored); err != nil || !loaded {
				t.Fatalf("restore: %v", err)
			}
			page := restored.Details(DetailQuery{})
			if len(page.Items) != 1 {
				t.Fatalf("restored %d details", len(page.Items))
			}
			row := page.Items[0]
			if row.WorkMode != "persistent" || row.RequestServiceTier != "priority" || row.EffectiveServiceTier != "flex" || row.ResponseServiceTier != "default" || row.ResponseModel != "actual" {
				t.Fatalf("lost response metadata: %+v", row)
			}
			if row.Tokens.ModalityTokens == nil || row.Tokens.ImageInputTokens == nil || *row.Tokens.ImageInputTokens != 0 || row.Tokens.AudioOutputTokens == nil || *row.Tokens.AudioOutputTokens != 2 || row.Tokens.CachedImageTokens != nil {
				t.Fatal("lost modality counters")
			}
			*row.Tokens.AudioOutputTokens = 9
			if *restored.Details(DetailQuery{}).Items[0].Tokens.AudioOutputTokens != 2 {
				t.Fatal("shared mutable token counts")
			}
			if row.Model != "alias" || row.CorrelationIDs != ids || row.RequestID != "log" || row.Tokens.TotalTokens != 10 {
				t.Fatalf("lost metadata: %+v", row)
			}
		})
	}
	var legacy RequestDetail
	if err := json.Unmarshal([]byte(`{"request_id":"legacy"}`), &legacy); err != nil {
		t.Fatal(err)
	}
	if legacy.CorrelationIDs != (core.CorrelationIDs{}) || legacy.RequestID != "legacy" {
		t.Fatal("legacy log ID was reinterpreted")
	}
}
