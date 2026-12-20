package executor

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

func TestWebImageSnapshotPrecedenceAndIsolation(t *testing.T) {
	cfg := &config.Config{}
	concurrency, retries := 2, 1
	cfg.Images.ChatGPTWeb.NAggregationConcurrency = &concurrency
	cfg.Images.ChatGPTWeb.NAggregationMaxRetries = &retries
	cfg.Images.ChatGPTWeb.NAggregationReturnPartial = true
	cfg.Images.ChatGPTWeb.ModelOutputFormats = map[string][]string{"gpt-image-2": {"jpg"}}
	defaults := resolveWebImageSnapshot(cfg, core.Options{}, nil)
	if defaults.NAggregationConcurrency != 2 || defaults.NAggregationMaxRetries != 1 || !defaults.NAggregationReturnPartial {
		t.Fatalf("missing aggregation options: %+v", defaults)
	}
	cfg.Images.ChatGPTWeb.ModelOutputFormats["gpt-image-2"][0] = "webp"
	if got := defaults.ModelOutputFormats["gpt-image-2"]; len(got) != 1 || got[0] != "jpeg" {
		t.Fatalf("aliased or unnormalized defaults: %v", got)
	}
	old := &chatGPTWebPreparedRequest{imageConfigSnapshot: core.ChatGPTWebImageConfigSnapshot{MaxN: 3, UsageModelProfiles: map[string]string{"x": "previous"}}}
	clone := resolveWebImageSnapshot(cfg, core.Options{}, old)
	clone.UsageModelProfiles["x"] = "changed"
	if clone.MaxN != 3 || old.imageConfigSnapshot.UsageModelProfiles["x"] != "previous" {
		t.Fatal("a retry must keep an independent request policy")
	}
	profiles := map[string]string{"x": "pinned"}
	pinned := core.NewChatGPTWebImageConfigSnapshot(cfg.Images, "by-model", profiles, "high")
	pinned.MaxN = 7
	profiles["x"] = "changed"
	opts := core.Options{Metadata: map[string]any{core.ChatGPTWebImageConfigSnapshotMetadataKey: pinned}}
	got := resolveWebImageSnapshot(cfg, opts, old)
	if got.MaxN != 7 || got.UsageModelProfiles["x"] != "pinned" || got.UsageAutoOutputQuality != "high" {
		t.Fatal("explicit request policy did not win")
	}
	got.ModelOutputFormats["gpt-image-2"][0] = "jpeg"
	if pinned.ModelOutputFormats["gpt-image-2"][0] != "webp" {
		t.Fatal("output format list shared by attempts")
	}
}
