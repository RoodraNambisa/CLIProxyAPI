package diff

import (
	"slices"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
)

func TestConfigChangeDetailsDomainOrder(t *testing.T) {
	old, next := &config.Config{}, &config.Config{}
	next.ManagementUI.APIKeyTraffic = new(false)
	next.Port = 8317
	next.UsageStatisticsMemoryRetentionDays = 5
	next.DisableCooling = true
	next.RequestErrorLog = new(true)
	next.RequestRetry = 2
	next.ProxyURL = "https://user:private@proxy.example:8443/path?value=private"
	next.QuotaExceeded.SwitchProject = true
	next.AuthMaintenance.Enable = true
	next.Routing.SessionAffinityFailover = new(false)
	next.APIKeys = []string{"private"}
	next.GeminiKey = []config.GeminiKey{{APIKey: "private"}}
	next.InteractionsKey = []config.GeminiKey{{APIKey: "private"}}
	next.ClaudeKey = []config.ClaudeKey{{APIKey: "private"}}
	next.XAI.Headers = map[string]string{"X-Test": "private"}
	next.Codex.StreamBootstrapTimeout = "30s"
	next.CodexFingerprint.SessionIdentityPoolSize = 3
	next.ChatGPTWeb.UsageCache.Path = " cache "
	next.ChatGPTWeb.LoginProxy.URLTemplate = "private"
	next.Images.ChatGPTWeb.BootstrapRetries = 2
	next.MetaKey = []config.MetaKey{{}}
	next.XAIKey = []config.XAIKey{{}}
	next.CodexKey = []config.CodexKey{{APIKey: "private"}}
	next.OAuthExcludedModels = map[string][]string{"example": {"m1"}}
	next.OAuthSettings = map[string][]config.OAuthModelSetting{"example": {{Name: "m1"}}}
	next.OAuthModelAlias = map[string][]config.OAuthModelAlias{"example": {{Name: "m1", Alias: "a1"}}}
	next.RemoteManagement.AccessPath = "private"
	next.RemoteManagement.PanelGitHubRepository = "https://panel.example/private"
	next.RemoteManagement.SecretKey = "private"
	next.OpenAICompatibility = []config.OpenAICompatibility{{Name: "test"}}
	next.VertexCompatAPIKey = []config.VertexCompatKey{{APIKey: "private"}}

	want := []string{
		"management-ui: display preferences updated",
		"port: 0 -> 8317",
		"usage-statistics-memory-retention-days: 0 -> 5",
		"disable-cooling: false -> true",
		"request-error-log: false -> true",
		"request-retry: 0 -> 2",
		"proxy-url: <none> -> https://proxy.example:8443",
		"quota-exceeded.switch-project: false -> true",
		"auth-maintenance.enable: false -> true",
		"routing.session-affinity-failover: true -> false",
		"api-keys count: 0 -> 1",
		"gemini-api-key count: 0 -> 1",
		"interactions-api-key count: 0 -> 1",
		"claude-api-key count: 0 -> 1",
		"xai: upstream address, global headers, request defaults or identity policy changed",
		`codex.stream-bootstrap-timeout: "" -> "30s"`,
		"codex-fingerprint.session-identity-pool-size: 1 -> 3",
		`chatgpt-web.usage-cache.path: "" -> "cache"`,
		"chatgpt-web.login-proxy.url-template-configured: false -> true",
		"images.chatgpt-web.bootstrap-retries: 0 -> 2",
		"meta-api-key: updated",
		"xai-api-key: updated",
		"codex-api-key count: 0 -> 1",
		"oauth-excluded-models[example]: added (1 entries)",
		"oauth-settings: updated",
		"oauth-model-alias[example]: added (1 entries)",
		"remote-management.access-path: created",
		"remote-management.panel-github-repository: <none> -> https://panel.example",
		"remote-management.secret-key: created",
		"openai-compatibility:",
		"  provider added: test (api-keys=0, models=0)",
		"vertex-api-key count: 0 -> 1",
	}
	if got := BuildConfigChangeDetails(old, next); !slices.Equal(got, want) {
		t.Fatalf("unexpected summary:\n%s", strings.Join(got, "\n"))
	}
}

func TestConfigChangeDetailsProviderFieldOrder(t *testing.T) {
	old, next := &config.Config{}, &config.Config{}
	headers := map[string]string{"X-Private": "private"}
	excluded := []string{"hidden", " HIDDEN "}
	old.ClaudeKey = []config.ClaudeKey{{Cloak: &config.CloakConfig{Mode: "auto"}}, {}}
	next.ClaudeKey = []config.ClaudeKey{{
		Headers: headers, Models: []config.ClaudeModel{{Name: "model"}}, ExcludedModels: excluded,
		Cloak: &config.CloakConfig{Mode: " always ", StrictMode: true, SensitiveWords: []string{"private"}},
	}, {Cloak: &config.CloakConfig{Mode: "never"}}}
	old.CodexKey = []config.CodexKey{{BaseURL: "https://example.test/old"}}
	next.CodexKey = []config.CodexKey{{
		Weight: new(3), RequestRetry: new(2), RequestScopedErrors: []config.RequestScopedErrorRule{{Match: []string{"private"}}},
		BaseURL: "https://example.test/new", ProxyURL: "https://user:private@proxy.test/private", Prefix: " team ",
		Websockets: true, DisableImageGeneration: new(config.DisableImageGenerationAll), AlphaSearch: true,
		APIKey: "private", Headers: headers, Models: []config.CodexModel{{Name: "model"}}, ExcludedModels: excluded,
	}}
	old.VertexCompatAPIKey = []config.VertexCompatKey{{}, {}}
	next.VertexCompatAPIKey = []config.VertexCompatKey{{}, {
		APIKey: "private", Headers: headers, Models: []config.VertexCompatModel{{Name: "model"}}, ExcludedModels: excluded,
	}}

	want := []string{
		"claude[0].headers: updated",
		"claude[0].models: updated (0 -> 1 entries)",
		"claude[0].excluded-models: updated (0 -> 1 entries)",
		"claude[0].cloak.mode: auto ->  always ",
		"claude[0].cloak.strict-mode: false -> true",
		"claude[0].cloak.sensitive-words: 0 -> 1",
		"codex[0].weight: updated",
		"codex[0].request-retry: updated",
		"codex[0].request-scoped-errors: updated",
		"codex[0].base-url: https://example.test -> https://example.test",
		"codex[0].proxy-url: <none> -> https://proxy.test",
		"codex[0].prefix:  -> team",
		"codex[0].websockets: false -> true",
		"codex[0].disable-image-generation changed",
		"codex[0].alpha-search: false -> true",
		"codex[0].api-key: updated",
		"codex[0].headers: updated",
		"codex[0].models: updated (0 -> 1 entries)",
		"codex[0].excluded-models: updated (0 -> 1 entries)",
		"vertex[1].api-key: updated",
		"vertex[1].models: updated (0 -> 1 entries)",
		"vertex[1].excluded-models: updated (0 -> 1 entries)",
		"vertex[1].headers: updated",
	}
	if got := BuildConfigChangeDetails(old, next); !slices.Equal(got, want) {
		t.Fatalf("unexpected provider summary:\n%s", strings.Join(got, "\n"))
	}
}

func TestConfigChangeDetailsOpaquePolicies(t *testing.T) {
	old, next := &config.Config{}, &config.Config{}
	next.RequestLogRetention.Days = 2
	next.RemoteManagement.RequestCapture.MaxRecords = 2
	next.Routing.ServiceTierPolicy = "private"
	next.Codex.TimeContext.Timezone = "private"
	next.ProxyRegion.Language = "private"
	next.ProxyIP = &config.ProxyIPConfig{LookupURL: "https://private.example"}
	next.Codex.BaseURL = "https://private.example"
	next.ChatGPTWeb.Sentinel.Remote.Nodes = []sentinelconfig.Node{{URL: "https://private.example", APIKey: "private"}}
	next.SentinelSolver.APIKeys = []string{"private"}
	next.ChatGPTWeb.ImageUsage.ModelProfiles = map[string]string{"private": "private"}
	next.ChatGPTWeb.LoginProxy.PlaceholderCharset = "private"
	next.Images.ChatGPTWeb.ModelOutputFormats = map[string][]string{"private": {"png"}}

	want := []string{
		"request-log-retention: cleanup limits updated",
		"remote-management.request-capture: capture policy updated",
		"routing.service-tier-policy changed",
		"codex.time-context changed",
		"global proxy region changed",
		"proxy-ip metadata settings changed",
		"codex.base-url: updated",
		"chatgpt-web.sentinel.remote: updated (addresses and keys omitted)",
		"sentinel-solver: updated (keys and property values omitted)",
		"chatgpt-web.image-usage.model-profiles: updated",
		"chatgpt-web.login-proxy.placeholder-charset: changed",
		"images.chatgpt-web.model-output-formats: updated",
	}
	if got := BuildConfigChangeDetails(old, next); !slices.Equal(got, want) {
		t.Fatalf("unexpected policy summary:\n%s", strings.Join(got, "\n"))
	}
}

func TestConfigChangeDetailsEffectiveModelLists(t *testing.T) {
	old, next := &config.Config{}, &config.Config{}
	old.Images.ImageModel = "first"
	next.Images.ImageModel = "first"
	next.Images.ImageModels = []string{" FIRST ", "first"}
	next.Images.ChatGPTWeb.ImageModels = []string{" first "}
	next.RemoteManagement.RequestCapture.MaxRecords = 100
	next.Routing.SessionAffinityFailover = new(true)
	if got := BuildConfigChangeDetails(old, next); got == nil || len(got) != 0 {
		t.Fatalf("equivalent defaults should produce an empty list, got %#v", got)
	}
	next.Images.ImageModels = append(next.Images.ImageModels, "second")
	next.Images.ChatGPTWeb.ImageModels = []string{" web ", "WEB", "first"}
	want := []string{
		"images.image-models: [first] -> [first second]",
		"images.chatgpt-web.image-models: [first] -> [web first]",
	}
	if got := BuildConfigChangeDetails(old, next); !slices.Equal(got, want) {
		t.Fatalf("unexpected resolved models: %v", got)
	}
}
