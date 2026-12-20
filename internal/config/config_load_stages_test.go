package config

import (
	"bytes"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestLoadConfigValidationOrder(t *testing.T) {
	for _, tc := range []struct {
		name, source, want string
	}{
		{
			"image shape before credential shape",
			"images: {chatgpt-web: {n-aggregation-concurrency: 1.5}}\ngemini-api-key: [{weight: 2.5}]",
			"images.chatgpt-web.n-aggregation-concurrency must be an integer between 1 and 10",
		},
		{
			"weight before retry and decode",
			"gemini-api-key: [{weight: 1.5, request-retry: false}]\nport: []",
			"gemini-api-key[0].weight must be an integer",
		},
		{
			"merged column type before decode",
			"flag: &flag true\nbase: &base {usage-detail-columns: [model, *flag]}\nmanagement-ui: {<<: *base}\nport: []",
			"management-ui.usage-detail-columns[1] must be a string",
		},
		{
			"network before management",
			"max-request-body-bytes: -1\nremote-management: {access-path: '..'}",
			"max-request-body-bytes must be non-negative",
		},
		{
			"model catalog before management",
			"models: {catalog: relative.json}\nremote-management: {access-path: '..'}",
			"models: expected an absolute file path or HTTP(S) catalog URL without credentials",
		},
		{
			"management before codex normalization",
			"remote-management: {access-path: '..'}\ncodex: {turn-state-policy: unknown}",
			"invalid remote-management.access-path: must not be \"..\"",
		},
		{
			"image formats before model profiles",
			"images: {chatgpt-web: {model-output-formats: {unknown: [png]}}}\nchatgpt-web: {image-usage: {model-profiles: {other: bad}}}",
			`images.chatgpt-web.model-output-formats: unknown Web image alias "unknown"`,
		},
		{
			"model profiles before timeouts",
			"images: {codex-request-timeout-seconds: -1}\nchatgpt-web: {image-usage: {model-profiles: {unknown: gpt-image-2}}}",
			`chatgpt-web.image-usage.model-profiles: unknown Web image alias "unknown"`,
		},
		{
			"image timeout before log policy",
			"images: {codex-request-timeout-seconds: -1}\nrequest-log-retention: {days: -1}",
			"images.codex-request-timeout-seconds must be an integer between 0 and 86400",
		},
		{
			"usage preferences before billing fallback",
			"usage-correlation-id-mode: invalid\nusage-billing: {priorities: {bad: {}}}",
			"usage-correlation-id-mode must be masked, raw or off",
		},
		{
			"column identifiers before pricing fallback",
			"management-ui: {usage-detail-columns: [model, model]}\nusage-pricing: {models: {test: {input-per-million: -1}}}",
			"management-ui.usage-detail-columns[1] must be a unique identifier of 1 to 64 bytes",
		},
		{
			"web validation before routing fallback",
			"chatgpt-web: {usage-cache: {disk-threshold-mb: -1}}\nrouting: {session-affinity-rebind-on: unknown}",
			"chatgpt-web.usage-cache.disk-threshold-mb must be at least 1",
		},
		{
			"payload before credential identities",
			"payload: {replace: [{}]}\nclaude-api-key: [{credential-id: duplicate}, {credential-id: duplicate}]",
			"payload.replace rule 1: target.role must be system, developer, or user",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, parse := range []func([]byte) (*Config, error){ParseConfigBytes, ParseConfigSnapshot} {
				cfg, err := parse([]byte(tc.source))
				if cfg != nil || err == nil || err.Error() != tc.want {
					t.Fatalf("got config=%t, error=%v, want only %q", cfg != nil, err, tc.want)
				}
			}
		})
	}
}

func TestLoadConfigOptionalFallback(t *testing.T) {
	for _, tc := range []struct {
		name, source, wantPrefix string
	}{
		{"syntax", "port: [", "failed to parse config file:"},
		{"type", "port: []", "failed to parse config file:"},
		{"billing", "usage-billing: {priorities: {bad: {}}}", "usage-billing.priorities"},
		{"pricing", "usage-pricing: {models: {test: {input-per-million: -1}}}", "invalid usage-pricing model"},
		{"routing", "routing: {session-affinity-rebind-on: unknown}", "routing.session-affinity-rebind-on"},
		{"proxy", "proxy-pools: [{}]", "proxy-pools[0].name"},
		{"rewrite", "error-response-rewrites: [{}]", "error-response-rewrites[0] requires status-code"},
		{"image tool", "disabled-image-generation-tool-action: invalid", "invalid disabled-image-generation-tool-action"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte("debug: true\n" + tc.source + "\n")
			if cfg, err := ParseConfigBytes(raw); cfg != nil || err == nil || !strings.HasPrefix(err.Error(), tc.wantPrefix) {
				t.Fatalf("strict parse error = %v, want prefix %q", err, tc.wantPrefix)
			}
			cfg, err := ParseConfigSnapshot(raw)
			if err != nil || !reflect.DeepEqual(cfg, &Config{}) {
				t.Fatalf("optional parse must return an untagged empty config, error = %v", err)
			}
		})
	}
}

func TestLoadConfigOptionalDecodeErrors(t *testing.T) {
	source := []byte("port: []\nrouting: {service-tier-policy: invalid}\n")
	cfg, err := ParseConfigSnapshot(source)
	var typeErr *yaml.TypeError
	if cfg != nil || !errors.As(err, &typeErr) || !strings.HasPrefix(err.Error(), "failed to parse config with service tier policies: ") {
		t.Fatalf("expected wrapped service tier decode error, got %v", err)
	}
	cfg, err = ParseConfigSnapshot([]byte("port: []\nsentinel-solver: []\n"))
	if cfg != nil || err == nil || !strings.HasPrefix(err.Error(), "failed to parse sentinel-solver: ") {
		t.Fatalf("expected solver error, got %v", err)
	}
}

func TestLoadConfigMergedDefaultsAndIndex(t *testing.T) {
	source := []byte(`base: &defaults
  trusted-proxies: null
  request-log-retention: {days: 7}
  images: {enable-n-aggregation: null, enable-stream-flush: false, image-models: [" One ", ONE, two]}
<<: *defaults
error-logs-max-files: 0
remote-management: {access-path: " /local/ ", panel-github-repository: " "}
usage-correlation-id-mode: " RAW "
codex-api-key:
  - {credential-id: same, base-url: " "}
  - {credential-id: same, base-url: " https://example.test ", prefix: /team/}
---
error-logs-max-files: 99
`)
	cfg, err := ParseConfigBytes(source)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SourceETag != SourceETag(source) || cfg.TrustedProxies == nil || len(cfg.TrustedProxies) != 0 {
		t.Error("expected a full stream tag and an explicitly empty proxy list")
	}
	if cfg.RequestLogRetention.Days != 7 || cfg.ErrorLogsMaxFiles != 0 ||
		cfg.RequestLogRetention.MaxTotalSizeMB != DefaultObservability().RequestLogRetention.MaxTotalSizeMB {
		t.Error("explicit and omitted log limits must be resolved independently")
	}
	if cfg.Images.EnableNAggregation == nil || *cfg.Images.EnableNAggregation ||
		cfg.Images.EnableStreamFlush == nil || *cfg.Images.EnableStreamFlush ||
		!slices.Equal(cfg.Images.ImageModels, []string{"One", "two"}) {
		t.Error("image options lost explicit false, defaults or first-seen model order")
	}
	if cfg.RemoteManagement.AccessPath != "local" || cfg.UsageCorrelationIDMode != "raw" ||
		cfg.RemoteManagement.PanelGitHubRepository != DefaultPanelGitHubRepository {
		t.Error("management and usage values were not normalized")
	}
	ref, ok := cfg.APICredentialByID("same")
	if !ok || len(cfg.CodexKey) != 1 || ref.Value != &cfg.CodexKey[0] || cfg.CodexKey[0].Prefix != "team" {
		t.Error("credential validation and indexing must use the retained entries")
	}
}

func TestLoadConfigRejectsInvalidCredentialsBeforeRewrite(t *testing.T) {
	source := []byte("remote-management: {secret-key: synthetic-only}\nclaude-api-key: [{credential-id: duplicate}, {credential-id: duplicate}]\n")
	path := streamFixture(t, source)
	for _, optional := range []bool{false, true} {
		if cfg, err := LoadConfigOptional(path, optional); cfg != nil || err == nil || err.Error() != "invalid or duplicate credential-id" {
			t.Fatalf("optional=%t, expected credential rejection, got %v", optional, err)
		}
		got, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(got, source) {
			t.Fatalf("failed load changed the source, read error = %v", err)
		}
	}
}

func TestLoadConfigSnapshotPresence(t *testing.T) {
	missing, err := ParseConfigSnapshot(nil)
	if err != nil || !reflect.DeepEqual(missing, &Config{}) {
		t.Fatalf("missing snapshot must have no tag or defaults, error = %v", err)
	}
	empty, err := ParseConfigSnapshot([]byte{})
	if err != nil || !reflect.DeepEqual(empty, &Config{SourceETag: SourceETag([]byte{})}) {
		t.Fatalf("empty snapshot must have only its tag, error = %v", err)
	}
	for _, source := range []string{"  \n", "# comment\n"} {
		cfg, errParse := ParseConfigSnapshot([]byte(source))
		if errParse != nil || cfg == nil || cfg.SourceETag != SourceETag([]byte(source)) || cfg.Pprof.Addr != DefaultPprofAddr {
			t.Fatalf("nonempty snapshot must have a tag and defaults, error = %v", errParse)
		}
	}
}

func TestLoadConfigIsolatesMutableDefaults(t *testing.T) {
	source := []byte("error-logs-max-files: -1\nimages: {codex-model: ' ', unsupported-status-code: 399}\n")
	first, err := ParseConfigBytes(source)
	if err != nil {
		t.Fatal(err)
	}
	second, err := ParseConfigBytes(source)
	if err != nil {
		t.Fatal(err)
	}
	if first.ErrorLogsMaxFiles != 10 || first.Images.CodexModel != "gpt-5.4" || first.Images.UnsupportedStatusCode != 400 {
		t.Fatal("invalid settings did not fall back to their load defaults")
	}
	for _, cfg := range []*Config{first, second} {
		if len(cfg.Images.Native.Generations.Models) == 0 || len(cfg.Images.Native.Edits.Models) == 0 ||
			cfg.Images.EnableNAggregation == nil || cfg.Images.EnableStreamFlush == nil {
			t.Fatal("missing image defaults")
		}
	}
	first.Images.Native.Generations.Models[0] = "custom"
	*first.Images.EnableNAggregation = true
	*first.Images.EnableStreamFlush = false
	if first.Images.Native.Edits.Models[0] == "custom" || second.Images.Native.Generations.Models[0] == "custom" ||
		*second.Images.EnableNAggregation || !*second.Images.EnableStreamFlush {
		t.Fatal("changing one snapshot affected another endpoint or load")
	}
}
