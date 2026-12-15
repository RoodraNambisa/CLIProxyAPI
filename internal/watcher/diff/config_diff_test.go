package diff

import (
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
)

func TestCodexServiceTierConfigChangeDetails(t *testing.T) {
	oldCfg, newCfg := &config.Config{}, &config.Config{Codex: config.CodexConfig{AllowClientServiceTier: true}}
	if changes := BuildConfigChangeDetails(oldCfg, newCfg); len(changes) != 1 || changes[0] != "codex.allow-client-service-tier: false -> true" {
		t.Fatalf("service tier update was not reported: %v", changes)
	}
	if changes := BuildConfigChangeDetails(newCfg, newCfg); len(changes) != 0 {
		t.Fatal("unchanged service tier setting produced a change")
	}
}

func TestCodexAlphaSearchConfigChangeDetails(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		oldCfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "private-fixture", BaseURL: "https://example.invalid", AlphaSearch: !enabled}}}
		newCfg := &config.Config{CodexKey: []config.CodexKey{{APIKey: "private-fixture", BaseURL: "https://example.invalid", AlphaSearch: enabled}}}
		changes := BuildConfigChangeDetails(oldCfg, newCfg)
		if len(changes) != 1 || !strings.Contains(changes[0], "codex[0].alpha-search:") || strings.Contains(changes[0], "private-fixture") {
			t.Fatalf("unexpected capability change details: %#v", changes)
		}
		if got := BuildConfigChangeDetails(newCfg, newCfg); len(got) != 0 {
			t.Fatal("unchanged configuration produced a change")
		}
	}
}

func TestImageBootstrapConfigChangeDetails(t *testing.T) {
	oldCfg, newCfg := &config.Config{}, &config.Config{}
	newCfg.Images.ChatGPTWeb.BootstrapTimeoutSeconds = 10
	newCfg.Images.ChatGPTWeb.BootstrapRetries = 1
	changes := strings.Join(BuildConfigChangeDetails(oldCfg, newCfg), "\n")
	for _, expected := range []string{"images.chatgpt-web.bootstrap-timeout-seconds: 0 -> 10", "images.chatgpt-web.bootstrap-retries: 0 -> 1"} {
		if !strings.Contains(changes, expected) {
			t.Fatalf("missing %s in %s", expected, changes)
		}
	}
	if changes := BuildConfigChangeDetails(newCfg, newCfg); len(changes) != 0 {
		t.Fatal("unchanged bootstrap policy produced a diff")
	}
}

func TestImageReasoningConfigChangeDetails(t *testing.T) {
	oldCfg, newCfg := &config.Config{}, &config.Config{}
	newCfg.Images.ChatGPTWeb.ReasoningMode = "auto"
	if changes := BuildConfigChangeDetails(oldCfg, newCfg); len(changes) != 0 {
		t.Fatal(changes)
	}
	newCfg.Images.ChatGPTWeb.ReasoningMode = "instant"
	changes := strings.Join(BuildConfigChangeDetails(oldCfg, newCfg), "\n")
	if !strings.Contains(changes, "images.chatgpt-web.reasoning-mode: auto -> instant") {
		t.Fatal(changes)
	}
}

func TestCodexLiveEnabledConfigChangeDetails(t *testing.T) {
	oldCfg, newCfg := &config.Config{}, &config.Config{Codex: config.CodexConfig{LiveEnabled: true}}
	if changes := BuildConfigChangeDetails(oldCfg, newCfg); len(changes) != 1 || changes[0] != "codex.live-enabled: false -> true" {
		t.Fatal("live admission change was not reported")
	}
	if changes := BuildConfigChangeDetails(newCfg, newCfg); len(changes) != 0 {
		t.Fatal("unchanged live admission produced a change")
	}
}

func TestCodexLiveMediaChangesDoNotExposeICECredentials(t *testing.T) {
	oldCfg, newCfg := &config.Config{}, &config.Config{Codex: config.CodexConfig{LiveMediaRelay: config.CodexLiveMediaRelayConfig{
		ICEServers: []config.CodexLiveICEServer{{URLs: []string{"turn:private.invalid"}, Username: "user-fixture", Credential: "secret-fixture"}},
	}}}
	changes := BuildConfigChangeDetails(oldCfg, newCfg)
	if len(changes) != 1 || changes[0] != "codex.live-media-relay: updated" {
		t.Fatal("media update did not produce safe change details")
	}
	if changes := BuildConfigChangeDetails(newCfg, newCfg); len(changes) != 0 {
		t.Fatal("unchanged media config produced change details")
	}
}

func TestBuildConfigChangeDetails(t *testing.T) {
	oldCfg := &config.Config{
		Port:    8080,
		AuthDir: "/tmp/auth-old",
		GeminiKey: []config.GeminiKey{
			{APIKey: "old", BaseURL: "http://old", ExcludedModels: []string{"old-model"}},
		},
		RemoteManagement: config.RemoteManagement{
			AllowRemote:            false,
			SecretKey:              "old",
			DisableControlPanel:    false,
			DisableAutoUpdatePanel: false,
			PanelGitHubRepository:  "repo-old",
		},
		OAuthExcludedModels: map[string][]string{
			"providerA": {"m1"},
		},
		OpenAICompatibility: []config.OpenAICompatibility{
			{
				Name: "compat-a",
				APIKeyEntries: []config.OpenAICompatibilityAPIKey{
					{APIKey: "k1"},
				},
				Models: []config.OpenAICompatibilityModel{{Name: "m1"}},
			},
		},
	}

	newCfg := &config.Config{
		Port:    9090,
		AuthDir: "/tmp/auth-new",
		GeminiKey: []config.GeminiKey{
			{APIKey: "old", BaseURL: "http://old", ExcludedModels: []string{"old-model", "extra"}},
		},
		RemoteManagement: config.RemoteManagement{
			AllowRemote:            true,
			SecretKey:              "new",
			DisableControlPanel:    true,
			DisableAutoUpdatePanel: true,
			PanelGitHubRepository:  "repo-new",
		},
		OAuthExcludedModels: map[string][]string{
			"providerA": {"m1", "m2"},
			"providerB": {"x"},
		},
		OpenAICompatibility: []config.OpenAICompatibility{
			{
				Name: "compat-a",
				APIKeyEntries: []config.OpenAICompatibilityAPIKey{
					{APIKey: "k1"},
				},
				Models: []config.OpenAICompatibilityModel{{Name: "m1"}, {Name: "m2"}},
			},
			{
				Name: "compat-b",
				APIKeyEntries: []config.OpenAICompatibilityAPIKey{
					{APIKey: "k2"},
				},
			},
		},
	}

	details := BuildConfigChangeDetails(oldCfg, newCfg)

	expectContains(t, details, "port: 8080 -> 9090")
	expectContains(t, details, "auth-dir: /tmp/auth-old -> /tmp/auth-new")
	expectContains(t, details, "gemini[0].excluded-models: updated (1 -> 2 entries)")
	expectContains(t, details, "remote-management.allow-remote: false -> true")
	expectContains(t, details, "remote-management.disable-auto-update-panel: false -> true")
	expectContains(t, details, "remote-management.secret-key: updated")
	expectContains(t, details, "oauth-excluded-models[providera]: updated (1 -> 2 entries)")
	expectContains(t, details, "oauth-excluded-models[providerb]: added (1 entries)")
	expectContains(t, details, "openai-compatibility:")
	expectContains(t, details, "  provider added: compat-b (api-keys=1, models=0)")
	expectContains(t, details, "  provider updated: compat-a (models 1 -> 2)")
}

func TestBuildConfigChangeDetails_NoChanges(t *testing.T) {
	cfg := &config.Config{
		Port: 8080,
	}
	if details := BuildConfigChangeDetails(cfg, cfg); len(details) != 0 {
		t.Fatalf("expected no change entries, got %v", details)
	}
}

func TestBuildConfigChangeDetails_ErrorResponseRewriteFilters(t *testing.T) {
	details := BuildConfigChangeDetails(&config.Config{}, &config.Config{SDKConfig: sdkconfig.SDKConfig{
		ErrorResponseRewrites: []sdkconfig.ErrorResponseRewriteRule{{
			Sources:            []string{"chatgpt-web"},
			AuthPriorities:     []int{-1},
			StatusCode:         400,
			ResponseStatusCode: 429,
		}},
	}})
	expectContains(t, details, "error-response-rewrites: updated")
}

func TestBuildConfigChangeDetails_CodexSessionIdentitySpoof(t *testing.T) {
	disabled := false
	details := BuildConfigChangeDetails(&config.Config{}, &config.Config{
		Codex: config.CodexConfig{
			SpoofSessionIdentity:    true,
			TurnStatePolicy:         config.CodexTurnStatePolicySameAccountOnly,
			EnforceSoftwareIdentity: &disabled,
		},
		CodexFingerprint: config.CodexFingerprintConfig{SessionIdentityPoolSize: 4},
	})
	expectContains(t, details, "codex.spoof-session-identity: false -> true")
	expectContains(t, details, "codex.turn-state-policy: guard-cross-account -> same-account-only")
	expectContains(t, details, "codex.enforce-software-identity: true -> false")
	expectContains(t, details, "codex-fingerprint.session-identity-pool-size: 1 -> 4")
}

func TestBuildConfigChangeDetails_ChatGPTWebTokenUsageEstimation(t *testing.T) {
	disabled := false
	enabled := true
	oldThreshold := int64(1)
	newThreshold := int64(2)
	oldMaximum := int64(16)
	newMaximum := int64(32)
	fallbackEnabled := true
	fallbackOutputTokens := int64(2500)
	details := BuildConfigChangeDetails(&config.Config{}, &config.Config{
		ChatGPTWeb: config.ChatGPTWebConfig{
			EstimateTokenUsage: &disabled,
			UsageCache: config.ChatGPTWebUsageCacheConfig{
				Enabled: &enabled, DiskThresholdMB: &newThreshold, MaxDiskSizeMB: &newMaximum, Path: "/tmp/usage",
			},
			ImageUsage: config.ChatGPTWebImageUsageConfig{
				AutoOutputQuality: "high",
				FallbackUsage: config.ChatGPTWebImageFallbackUsageConfig{
					Enabled:           &fallbackEnabled,
					OutputImageTokens: &fallbackOutputTokens,
				},
			},
		},
	})
	expectContains(t, details, "chatgpt-web.estimate-token-usage: true -> false")
	oldCfg := &config.Config{ChatGPTWeb: config.ChatGPTWebConfig{UsageCache: config.ChatGPTWebUsageCacheConfig{
		DiskThresholdMB: &oldThreshold, MaxDiskSizeMB: &oldMaximum,
	}}}
	details = BuildConfigChangeDetails(oldCfg, &config.Config{ChatGPTWeb: config.ChatGPTWebConfig{
		UsageCache: config.ChatGPTWebUsageCacheConfig{
			Enabled: &enabled, DiskThresholdMB: &newThreshold, MaxDiskSizeMB: &newMaximum, Path: "/tmp/usage",
		},
		ImageUsage: config.ChatGPTWebImageUsageConfig{
			AutoOutputQuality: "high",
			FallbackUsage: config.ChatGPTWebImageFallbackUsageConfig{
				Enabled:           &fallbackEnabled,
				OutputImageTokens: &fallbackOutputTokens,
			},
		},
	}})
	for _, expected := range []string{
		"chatgpt-web.usage-cache.enabled: false -> true",
		"chatgpt-web.usage-cache.disk-threshold-mb: 1 -> 2",
		"chatgpt-web.usage-cache.max-disk-size-mb: 16 -> 32",
		`chatgpt-web.usage-cache.path: "" -> "/tmp/usage"`,
		"chatgpt-web.image-usage.auto-output-quality: medium -> high",
		"chatgpt-web.image-usage.fallback-usage.enabled: false -> true",
		"chatgpt-web.image-usage.fallback-usage.output-image-tokens: 2000 -> 2500",
	} {
		expectContains(t, details, expected)
	}
}

func TestBuildConfigChangeDetails_ChatGPTWebImagePollStallBreaker(t *testing.T) {
	disabled := false
	stallSeconds := 300
	details := BuildConfigChangeDetails(&config.Config{}, &config.Config{SDKConfig: config.SDKConfig{
		Images: config.ImagesConfig{
			ChatGPTWeb: config.ChatGPTWebImageConfig{
				PollStallBreakerEnabled: &disabled,
				PollStallSeconds:        &stallSeconds,
			},
		},
	}})
	expectContains(t, details, "images.chatgpt-web.poll-stall-breaker-enabled: true -> false")
	expectContains(t, details, "images.chatgpt-web.poll-stall-seconds: 120 -> 300")
}

func TestBuildConfigChangeDetails_ChatGPTWebImageMIMENormalization(t *testing.T) {
	disabled := false
	details := BuildConfigChangeDetails(&config.Config{}, &config.Config{SDKConfig: config.SDKConfig{
		Images: config.ImagesConfig{
			ChatGPTWeb: config.ChatGPTWebImageConfig{
				NormalizeMismatchedImageMIME: true,
				NormalizeRemoteImageMIME:     &disabled,
			},
		},
	}})
	expectContains(t, details, "images.chatgpt-web.normalize-mismatched-image-mime: false -> true")
	expectContains(t, details, "images.chatgpt-web.normalize-remote-image-mime: true -> false")
}

func TestBuildConfigChangeDetails_ChatGPTWebImageErrorSanitization(t *testing.T) {
	details := BuildConfigChangeDetails(&config.Config{}, &config.Config{SDKConfig: config.SDKConfig{
		Images: config.ImagesConfig{
			ChatGPTWeb: config.ChatGPTWebImageConfig{SanitizeErrorResponses: true},
		},
	}})
	expectContains(t, details, "images.chatgpt-web.sanitize-error-responses: false -> true")
}

func TestBuildConfigChangeDetailsDoesNotExposeLoginProxyTemplate(t *testing.T) {
	oldConfig := &config.Config{ChatGPTWeb: config.ChatGPTWebConfig{LoginProxy: config.ChatGPTWebLoginProxyConfig{
		URLTemplate: "http://user:old-secret@old-proxy.example:8080",
	}}}
	newConfig := &config.Config{ChatGPTWeb: config.ChatGPTWebConfig{LoginProxy: config.ChatGPTWebLoginProxyConfig{
		Enabled:     true,
		URLTemplate: "http://user:new-secret@new-proxy.example:8080",
	}}}
	details := BuildConfigChangeDetails(oldConfig, newConfig)
	expectContains(t, details, "chatgpt-web.login-proxy.enabled: false -> true")
	expectContains(t, details, "chatgpt-web.login-proxy.url-template: changed")
	joined := strings.Join(details, "\n")
	for _, secret := range []string{"old-secret", "new-secret", "old-proxy.example", "new-proxy.example"} {
		if strings.Contains(joined, secret) {
			t.Fatalf("config diff exposed login proxy material %q: %s", secret, details)
		}
	}
}

func TestBuildConfigChangeDetails_RoutingPriorityOverrides(t *testing.T) {
	limit := 2
	oldCfg := &config.Config{}
	newCfg := &config.Config{
		Routing: config.RoutingConfig{
			PriorityOverrides: []config.RoutingPriorityOverride{
				{Priority: 0, Strategy: "fill-first", MaxRetryCredentials: &limit},
			},
		},
	}

	details := BuildConfigChangeDetails(oldCfg, newCfg)
	expectContains(t, details, "routing.priority-overrides: updated")
}

func TestBuildConfigChangeDetails_GeminiVertexHeadersAndForceMappings(t *testing.T) {
	oldCfg := &config.Config{
		GeminiKey: []config.GeminiKey{
			{APIKey: "g1", Headers: map[string]string{"H": "1"}, ExcludedModels: []string{"a"}},
		},
		VertexCompatAPIKey: []config.VertexCompatKey{
			{APIKey: "v1", BaseURL: "http://v-old", Models: []config.VertexCompatModel{{Name: "m1"}}},
		},
	}
	newCfg := &config.Config{
		GeminiKey: []config.GeminiKey{
			{APIKey: "g1", Headers: map[string]string{"H": "2"}, ExcludedModels: []string{"a", "b"}},
		},
		VertexCompatAPIKey: []config.VertexCompatKey{
			{APIKey: "v1", BaseURL: "http://v-new", Models: []config.VertexCompatModel{{Name: "m1"}, {Name: "m2"}}},
		},
	}

	details := BuildConfigChangeDetails(oldCfg, newCfg)
	expectContains(t, details, "gemini[0].headers: updated")
	expectContains(t, details, "gemini[0].excluded-models: updated (1 -> 2 entries)")
}

func TestBuildConfigChangeDetails_InteractionsKeys(t *testing.T) {
	oldCfg := &config.Config{InteractionsKey: []config.GeminiKey{{
		APIKey:         "old-key",
		BaseURL:        "https://old.example.com",
		ProxyURL:       "http://old-proxy.example.com",
		Prefix:         "old",
		Headers:        map[string]string{"X-Test": "old"},
		Models:         []config.GeminiModel{{Name: "gemini-2.5-flash", Alias: "flash"}},
		ExcludedModels: []string{"gemini-2.5-pro"},
	}}}
	newCfg := &config.Config{InteractionsKey: []config.GeminiKey{{
		APIKey:         "new-key",
		BaseURL:        "https://new.example.com",
		ProxyURL:       "http://new-proxy.example.com",
		Prefix:         "new",
		Headers:        map[string]string{"X-Test": "new"},
		Models:         []config.GeminiModel{{Name: "gemini-3-flash", Alias: "flash"}},
		ExcludedModels: []string{"gemini-3-pro"},
	}}}

	details := BuildConfigChangeDetails(oldCfg, newCfg)
	expectContains(t, details, "interactions[0].api-key: updated")
	expectContains(t, details, "interactions[0].base-url: https://old.example.com -> https://new.example.com")
	expectContains(t, details, "interactions[0].proxy-url: http://old-proxy.example.com -> http://new-proxy.example.com")
	expectContains(t, details, "interactions[0].prefix: old -> new")
	expectContains(t, details, "interactions[0].headers: updated")
	expectContains(t, details, "interactions[0].models: updated (1 -> 1 entries)")
	expectContains(t, details, "interactions[0].excluded-models: updated (1 -> 1 entries)")
}

func TestBuildConfigChangeDetails_ModelPrefixes(t *testing.T) {
	oldCfg := &config.Config{
		GeminiKey: []config.GeminiKey{
			{APIKey: "g1", Prefix: "old-g", BaseURL: "http://g", ProxyURL: "http://gp"},
		},
		ClaudeKey: []config.ClaudeKey{
			{APIKey: "c1", Prefix: "old-c", BaseURL: "http://c", ProxyURL: "http://cp"},
		},
		CodexKey: []config.CodexKey{
			{APIKey: "x1", Prefix: "old-x", BaseURL: "http://x", ProxyURL: "http://xp"},
		},
		VertexCompatAPIKey: []config.VertexCompatKey{
			{APIKey: "v1", Prefix: "old-v", BaseURL: "http://v", ProxyURL: "http://vp"},
		},
	}
	newCfg := &config.Config{
		GeminiKey: []config.GeminiKey{
			{APIKey: "g1", Prefix: "new-g", BaseURL: "http://g", ProxyURL: "http://gp"},
		},
		ClaudeKey: []config.ClaudeKey{
			{APIKey: "c1", Prefix: "new-c", BaseURL: "http://c", ProxyURL: "http://cp"},
		},
		CodexKey: []config.CodexKey{
			{APIKey: "x1", Prefix: "new-x", BaseURL: "http://x", ProxyURL: "http://xp"},
		},
		VertexCompatAPIKey: []config.VertexCompatKey{
			{APIKey: "v1", Prefix: "new-v", BaseURL: "http://v", ProxyURL: "http://vp"},
		},
	}

	changes := BuildConfigChangeDetails(oldCfg, newCfg)
	expectContains(t, changes, "gemini[0].prefix: old-g -> new-g")
	expectContains(t, changes, "claude[0].prefix: old-c -> new-c")
	expectContains(t, changes, "codex[0].prefix: old-x -> new-x")
	expectContains(t, changes, "vertex[0].prefix: old-v -> new-v")
}

func TestBuildConfigChangeDetails_NilSafe(t *testing.T) {
	if details := BuildConfigChangeDetails(nil, &config.Config{}); len(details) != 0 {
		t.Fatalf("expected empty change list when old nil, got %v", details)
	}
	if details := BuildConfigChangeDetails(&config.Config{}, nil); len(details) != 0 {
		t.Fatalf("expected empty change list when new nil, got %v", details)
	}
}

func TestBuildConfigChangeDetails_SecretsAndCounts(t *testing.T) {
	oldCfg := &config.Config{
		SDKConfig: sdkconfig.SDKConfig{
			APIKeys: []string{"a"},
		},
		RemoteManagement: config.RemoteManagement{
			SecretKey: "",
		},
	}
	newCfg := &config.Config{
		SDKConfig: sdkconfig.SDKConfig{
			APIKeys: []string{"a", "b", "c"},
		},
		RemoteManagement: config.RemoteManagement{
			SecretKey: "new-secret",
		},
	}

	details := BuildConfigChangeDetails(oldCfg, newCfg)
	expectContains(t, details, "api-keys count: 1 -> 3")
	expectContains(t, details, "remote-management.secret-key: created")
}

func TestBuildConfigChangeDetails_FlagsAndKeys(t *testing.T) {
	oldCfg := &config.Config{
		Port:                   1000,
		AuthDir:                "/old",
		Debug:                  false,
		LoggingToFile:          false,
		UsageStatisticsEnabled: false,
		DisableCooling:         false,
		NoCooldownStatusCodes:  []int{429},
		FixedErrorCooldowns:    []config.FixedErrorCooldownRule{{StatusCode: 401, MessageContains: "old", CooldownSeconds: 60, Scope: "model"}},
		RequestRetry:           1,
		MaxRetryCredentials:    1,
		MaxRetryInterval:       1,
		WebsocketAuth:          false,
		QuotaExceeded:          config.QuotaExceeded{SwitchProject: false, SwitchPreviewModel: false, AntigravityCredits: false},
		ClaudeKey:              []config.ClaudeKey{{APIKey: "c1"}},
		CodexKey:               []config.CodexKey{{APIKey: "x1"}},
		RemoteManagement:       config.RemoteManagement{DisableControlPanel: false, PanelGitHubRepository: "old/repo", SecretKey: "keep"},
		SDKConfig: sdkconfig.SDKConfig{
			RequestLog:                 false,
			ProxyURL:                   "http://old-proxy",
			APIKeys:                    []string{"key-1"},
			ForceModelPrefix:           false,
			NonStreamKeepAliveInterval: 0,
		},
	}
	newCfg := &config.Config{
		Port:                   2000,
		AuthDir:                "/new",
		Debug:                  true,
		LoggingToFile:          true,
		RequestErrorLog:        new(true),
		UsageStatisticsEnabled: true,
		DisableCooling:         true,
		NoCooldownStatusCodes:  []int{401, 429},
		FixedErrorCooldowns:    []config.FixedErrorCooldownRule{{StatusCode: 401, MessageContains: "new", CooldownSeconds: 3600, Scope: "auth"}},
		RequestRetry:           2,
		MaxRetryCredentials:    3,
		MaxRetryInterval:       3,
		WebsocketAuth:          true,
		QuotaExceeded:          config.QuotaExceeded{SwitchProject: true, SwitchPreviewModel: true, AntigravityCredits: true},
		ClaudeKey: []config.ClaudeKey{
			{APIKey: "c1", BaseURL: "http://new", ProxyURL: "http://p", Headers: map[string]string{"H": "1"}, ExcludedModels: []string{"a"}},
			{APIKey: "c2"},
		},
		CodexKey: []config.CodexKey{
			{APIKey: "x1", BaseURL: "http://x", ProxyURL: "http://px", Headers: map[string]string{"H": "2"}, ExcludedModels: []string{"b"}},
			{APIKey: "x2"},
		},
		RemoteManagement: config.RemoteManagement{
			DisableControlPanel:    true,
			DisableAutoUpdatePanel: true,
			PanelGitHubRepository:  "new/repo",
			SecretKey:              "",
		},
		SDKConfig: sdkconfig.SDKConfig{
			RequestLog:                 true,
			ProxyURL:                   "http://new-proxy",
			APIKeys:                    []string{" key-1 ", "key-2"},
			ForceModelPrefix:           true,
			NonStreamKeepAliveInterval: 5,
		},
	}

	details := BuildConfigChangeDetails(oldCfg, newCfg)
	expectContains(t, details, "debug: false -> true")
	expectContains(t, details, "logging-to-file: false -> true")
	expectContains(t, details, "usage-statistics-enabled: false -> true")
	expectContains(t, details, "disable-cooling: false -> true")
	expectContains(t, details, "no-cooldown-status-codes: updated")
	expectContains(t, details, "fixed-error-cooldowns: updated")
	expectContains(t, details, "request-log: false -> true")
	expectContains(t, details, "request-error-log: false -> true")
	expectContains(t, details, "request-retry: 1 -> 2")
	expectContains(t, details, "max-retry-credentials: 1 -> 3")
	expectContains(t, details, "max-retry-interval: 1 -> 3")
	expectContains(t, details, "proxy-url: http://old-proxy -> http://new-proxy")
	expectContains(t, details, "ws-auth: false -> true")
	expectContains(t, details, "force-model-prefix: false -> true")
	expectContains(t, details, "nonstream-keepalive-interval: 0 -> 5")
	expectContains(t, details, "quota-exceeded.switch-project: false -> true")
	expectContains(t, details, "quota-exceeded.switch-preview-model: false -> true")
	expectContains(t, details, "quota-exceeded.antigravity-credits: false -> true")
	expectContains(t, details, "api-keys count: 1 -> 2")
	expectContains(t, details, "claude-api-key count: 1 -> 2")
	expectContains(t, details, "codex-api-key count: 1 -> 2")
	expectContains(t, details, "remote-management.disable-control-panel: false -> true")
	expectContains(t, details, "remote-management.disable-auto-update-panel: false -> true")
	expectContains(t, details, "remote-management.panel-github-repository: old -> new")
	expectContains(t, details, "remote-management.secret-key: deleted")
}

func TestBuildConfigChangeDetails_AllBranches(t *testing.T) {
	oldCfg := &config.Config{
		Port:                   1,
		AuthDir:                "/a",
		Debug:                  false,
		LoggingToFile:          false,
		UsageStatisticsEnabled: false,
		DisableCooling:         false,
		RequestRetry:           1,
		MaxRetryCredentials:    1,
		MaxRetryInterval:       1,
		WebsocketAuth:          false,
		QuotaExceeded:          config.QuotaExceeded{SwitchProject: false, SwitchPreviewModel: false, AntigravityCredits: false},
		GeminiKey: []config.GeminiKey{
			{APIKey: "g-old", BaseURL: "http://g-old", ProxyURL: "http://gp-old", Headers: map[string]string{"A": "1"}},
		},
		ClaudeKey: []config.ClaudeKey{
			{APIKey: "c-old", BaseURL: "http://c-old", ProxyURL: "http://cp-old", Headers: map[string]string{"H": "1"}, ExcludedModels: []string{"x"}},
		},
		CodexKey: []config.CodexKey{
			{APIKey: "x-old", BaseURL: "http://x-old", ProxyURL: "http://xp-old", Headers: map[string]string{"H": "1"}, ExcludedModels: []string{"x"}},
		},
		VertexCompatAPIKey: []config.VertexCompatKey{
			{APIKey: "v-old", BaseURL: "http://v-old", ProxyURL: "http://vp-old", Headers: map[string]string{"H": "1"}, Models: []config.VertexCompatModel{{Name: "m1"}}},
		},
		RemoteManagement: config.RemoteManagement{
			AllowRemote:            false,
			DisableControlPanel:    false,
			DisableAutoUpdatePanel: false,
			PanelGitHubRepository:  "old/repo",
			SecretKey:              "old",
		},
		SDKConfig: sdkconfig.SDKConfig{
			RequestLog: false,
			ProxyURL:   "http://old-proxy",
			APIKeys:    []string{" keyA "},
		},
		OAuthExcludedModels: map[string][]string{"p1": {"a"}},
		OpenAICompatibility: []config.OpenAICompatibility{
			{
				Name: "prov-old",
				APIKeyEntries: []config.OpenAICompatibilityAPIKey{
					{APIKey: "k1"},
				},
				Models: []config.OpenAICompatibilityModel{{Name: "m1"}},
			},
		},
	}
	newCfg := &config.Config{
		Port:                   2,
		AuthDir:                "/b",
		Debug:                  true,
		LoggingToFile:          true,
		UsageStatisticsEnabled: true,
		DisableCooling:         true,
		RequestRetry:           2,
		MaxRetryCredentials:    3,
		MaxRetryInterval:       3,
		WebsocketAuth:          true,
		QuotaExceeded:          config.QuotaExceeded{SwitchProject: true, SwitchPreviewModel: true, AntigravityCredits: true},
		GeminiKey: []config.GeminiKey{
			{APIKey: "g-new", BaseURL: "http://g-new", ProxyURL: "http://gp-new", Headers: map[string]string{"A": "2"}, ExcludedModels: []string{"x", "y"}},
		},
		ClaudeKey: []config.ClaudeKey{
			{APIKey: "c-new", BaseURL: "http://c-new", ProxyURL: "http://cp-new", Headers: map[string]string{"H": "2"}, ExcludedModels: []string{"x", "y"}},
		},
		CodexKey: []config.CodexKey{
			{APIKey: "x-new", BaseURL: "http://x-new", ProxyURL: "http://xp-new", Headers: map[string]string{"H": "2"}, ExcludedModels: []string{"x", "y"}},
		},
		VertexCompatAPIKey: []config.VertexCompatKey{
			{APIKey: "v-new", BaseURL: "http://v-new", ProxyURL: "http://vp-new", Headers: map[string]string{"H": "2"}, Models: []config.VertexCompatModel{{Name: "m1"}, {Name: "m2"}}},
		},
		RemoteManagement: config.RemoteManagement{
			AllowRemote:            true,
			DisableControlPanel:    true,
			DisableAutoUpdatePanel: true,
			PanelGitHubRepository:  "new/repo",
			SecretKey:              "",
		},
		SDKConfig: sdkconfig.SDKConfig{
			RequestLog: true,
			ProxyURL:   "http://new-proxy",
			APIKeys:    []string{"keyB"},
		},
		OAuthExcludedModels: map[string][]string{"p1": {"b", "c"}, "p2": {"d"}},
		OpenAICompatibility: []config.OpenAICompatibility{
			{
				Name: "prov-old",
				APIKeyEntries: []config.OpenAICompatibilityAPIKey{
					{APIKey: "k1"},
					{APIKey: "k2"},
				},
				Models: []config.OpenAICompatibilityModel{{Name: "m1"}, {Name: "m2"}},
			},
			{
				Name:          "prov-new",
				APIKeyEntries: []config.OpenAICompatibilityAPIKey{{APIKey: "k3"}},
			},
		},
	}

	changes := BuildConfigChangeDetails(oldCfg, newCfg)
	expectContains(t, changes, "port: 1 -> 2")
	expectContains(t, changes, "auth-dir: /a -> /b")
	expectContains(t, changes, "debug: false -> true")
	expectContains(t, changes, "logging-to-file: false -> true")
	expectContains(t, changes, "usage-statistics-enabled: false -> true")
	expectContains(t, changes, "disable-cooling: false -> true")
	expectContains(t, changes, "request-retry: 1 -> 2")
	expectContains(t, changes, "max-retry-credentials: 1 -> 3")
	expectContains(t, changes, "max-retry-interval: 1 -> 3")
	expectContains(t, changes, "proxy-url: http://old-proxy -> http://new-proxy")
	expectContains(t, changes, "ws-auth: false -> true")
	expectContains(t, changes, "quota-exceeded.switch-project: false -> true")
	expectContains(t, changes, "quota-exceeded.switch-preview-model: false -> true")
	expectContains(t, changes, "quota-exceeded.antigravity-credits: false -> true")
	expectContains(t, changes, "api-keys: values updated (count unchanged, redacted)")
	expectContains(t, changes, "gemini[0].base-url: http://g-old -> http://g-new")
	expectContains(t, changes, "gemini[0].proxy-url: http://gp-old -> http://gp-new")
	expectContains(t, changes, "gemini[0].api-key: updated")
	expectContains(t, changes, "gemini[0].headers: updated")
	expectContains(t, changes, "gemini[0].excluded-models: updated (0 -> 2 entries)")
	expectContains(t, changes, "claude[0].base-url: http://c-old -> http://c-new")
	expectContains(t, changes, "claude[0].proxy-url: http://cp-old -> http://cp-new")
	expectContains(t, changes, "claude[0].api-key: updated")
	expectContains(t, changes, "claude[0].headers: updated")
	expectContains(t, changes, "claude[0].excluded-models: updated (1 -> 2 entries)")
	expectContains(t, changes, "codex[0].base-url: http://x-old -> http://x-new")
	expectContains(t, changes, "codex[0].proxy-url: http://xp-old -> http://xp-new")
	expectContains(t, changes, "codex[0].api-key: updated")
	expectContains(t, changes, "codex[0].headers: updated")
	expectContains(t, changes, "codex[0].excluded-models: updated (1 -> 2 entries)")
	expectContains(t, changes, "vertex[0].base-url: http://v-old -> http://v-new")
	expectContains(t, changes, "vertex[0].proxy-url: http://vp-old -> http://vp-new")
	expectContains(t, changes, "vertex[0].api-key: updated")
	expectContains(t, changes, "vertex[0].models: updated (1 -> 2 entries)")
	expectContains(t, changes, "vertex[0].headers: updated")
	expectContains(t, changes, "oauth-excluded-models[p1]: updated (1 -> 2 entries)")
	expectContains(t, changes, "oauth-excluded-models[p2]: added (1 entries)")
	expectContains(t, changes, "remote-management.allow-remote: false -> true")
	expectContains(t, changes, "remote-management.disable-control-panel: false -> true")
	expectContains(t, changes, "remote-management.disable-auto-update-panel: false -> true")
	expectContains(t, changes, "remote-management.panel-github-repository: old -> new")
	expectContains(t, changes, "remote-management.secret-key: deleted")
	expectContains(t, changes, "openai-compatibility:")
}

func TestFormatProxyURL(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty", in: "", want: "<none>"},
		{name: "invalid", in: "http://[::1", want: "<redacted>"},
		{name: "fullURLRedactsUserinfoAndPath", in: "http://user:pass@example.com:8080/path?x=1#frag", want: "http://example.com:8080"},
		{name: "socks5RedactsUserinfoAndPath", in: "socks5://user:pass@192.168.1.1:1080/path?x=1", want: "socks5://192.168.1.1:1080"},
		{name: "socks5HostPort", in: "socks5://proxy.example.com:1080/", want: "socks5://proxy.example.com:1080"},
		{name: "hostPortNoScheme", in: "example.com:1234/path?x=1", want: "example.com:1234"},
		{name: "relativePathRedacted", in: "/just/path", want: "<redacted>"},
		{name: "schemeAndHost", in: "https://example.com", want: "https://example.com"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := formatProxyURL(tt.in); got != tt.want {
				t.Fatalf("expected %q, got %q", tt.want, got)
			}
		})
	}
}

func TestBuildConfigChangeDetails_SecretUpdate(t *testing.T) {
	oldCfg := &config.Config{
		RemoteManagement: config.RemoteManagement{
			SecretKey: "old",
		},
	}
	newCfg := &config.Config{
		RemoteManagement: config.RemoteManagement{
			SecretKey: "new",
		},
	}

	changes := BuildConfigChangeDetails(oldCfg, newCfg)
	expectContains(t, changes, "remote-management.secret-key: updated")
}

func TestBuildConfigChangeDetails_CountBranches(t *testing.T) {
	oldCfg := &config.Config{}
	newCfg := &config.Config{
		GeminiKey: []config.GeminiKey{{APIKey: "g"}},
		ClaudeKey: []config.ClaudeKey{{APIKey: "c"}},
		CodexKey:  []config.CodexKey{{APIKey: "x"}},
		VertexCompatAPIKey: []config.VertexCompatKey{
			{APIKey: "v", BaseURL: "http://v"},
		},
	}

	changes := BuildConfigChangeDetails(oldCfg, newCfg)
	expectContains(t, changes, "gemini-api-key count: 0 -> 1")
	expectContains(t, changes, "claude-api-key count: 0 -> 1")
	expectContains(t, changes, "codex-api-key count: 0 -> 1")
	expectContains(t, changes, "vertex-api-key count: 0 -> 1")
}

func TestTrimStrings(t *testing.T) {
	out := trimStrings([]string{" a ", "b", "  c"})
	if len(out) != 3 || out[0] != "a" || out[1] != "b" || out[2] != "c" {
		t.Fatalf("unexpected trimmed strings: %v", out)
	}
}

func TestCodexMultiAgentV2ChangeDetails(t *testing.T) {
	oldCfg, nextCfg := &config.Config{}, &config.Config{}
	nextCfg.Codex.OptimizeMultiAgentV2 = true
	changes := BuildConfigChangeDetails(oldCfg, nextCfg)
	if len(changes) != 1 || changes[0] != "codex.optimize-multi-agent-v2: false -> true" {
		t.Fatal("missing or noisy multi-agent change detail")
	}
	if len(BuildConfigChangeDetails(nextCfg, nextCfg)) != 0 {
		t.Fatal("unchanged policy generated a diff")
	}
}

func TestSessionAffinityAcrossPrioritiesChangeDetails(t *testing.T) {
	oldCfg, nextCfg := &config.Config{}, &config.Config{}
	nextCfg.Routing.SessionAffinityAcrossPriorities = true
	changes := BuildConfigChangeDetails(oldCfg, nextCfg)
	if len(changes) != 1 || changes[0] != "routing.session-affinity-across-priorities: false -> true" || len(BuildConfigChangeDetails(nextCfg, nextCfg)) != 0 {
		t.Fatal("missing or noisy affinity change detail")
	}
}

func TestSessionAffinitySubagentsChangeDetails(t *testing.T) {
	oldCfg, nextCfg := &config.Config{}, &config.Config{}
	nextCfg.Routing.SessionAffinitySubagents = true
	changes := BuildConfigChangeDetails(oldCfg, nextCfg)
	if len(changes) != 1 || changes[0] != "routing.session-affinity-subagents: false -> true" || len(BuildConfigChangeDetails(nextCfg, nextCfg)) != 0 {
		t.Fatal("missing or noisy subagent affinity change detail")
	}
}

func TestSessionAffinityLCPChangeDetails(t *testing.T) {
	oldCfg, nextCfg := &config.Config{}, &config.Config{}
	nextCfg.Routing.SessionAffinityLCP = true
	changes := BuildConfigChangeDetails(oldCfg, nextCfg)
	if len(changes) != 1 || changes[0] != "routing.session-affinity-lcp: false -> true" || len(BuildConfigChangeDetails(nextCfg, nextCfg)) != 0 {
		t.Fatal("missing or noisy history affinity change detail")
	}
}

func TestSessionAffinityUseHistoryChangeDetails(t *testing.T) {
	oldCfg, nextCfg := &config.Config{}, &config.Config{}
	on, off := true, false
	nextCfg.Routing.SessionAffinityUseHistory = &on
	if len(BuildConfigChangeDetails(oldCfg, nextCfg)) != 0 {
		t.Fatal("explicit default produced a noisy history policy change")
	}
	nextCfg.Routing.SessionAffinityUseHistory = &off
	changes := BuildConfigChangeDetails(oldCfg, nextCfg)
	if len(changes) != 1 || changes[0] != "routing.session-affinity-use-history: true -> false" {
		t.Fatal("history disable was not reported")
	}
}

func TestBuildConfigChangeDetails_ChatGPTWebGIFAspectRatio(t *testing.T) {
	tolerance := 5.0
	next := &config.Config{}
	next.Images.ChatGPTWeb.GIFAllowAspectRatioMismatch = true
	next.Images.ChatGPTWeb.GIFAspectRatioMaxErrorPercent = &tolerance
	details := BuildConfigChangeDetails(&config.Config{}, next)
	expectContains(t, details, "images.chatgpt-web.gif-allow-aspect-ratio-mismatch: false -> true")
	expectContains(t, details, "images.chatgpt-web.gif-aspect-ratio-max-error-percent: 1 -> 5")
}
