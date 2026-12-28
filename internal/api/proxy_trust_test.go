package api

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/usage"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	log "github.com/sirupsen/logrus"
)

const testBridge = "10.42.0.1"

func sampleGateway() string { return testBridge }

func TestZeaburPodNeedsPlatformAndGateway(t *testing.T) {
	env := map[string]string{"ZEABUR": "true", "ZEABUR_SERVICE_ID": "svc", "ZEABUR_ENVIRONMENT_ID": "env", "ZEABUR_PROJECT_ID": "project", "KUBERNETES_SERVICE_HOST": "10.43.0.1"}
	lookup := func(key string) string { return env[key] }
	if !inZeaburPod(lookup) {
		t.Fatal("expected deployment markers")
	}
	for key, value := range env {
		env[key] = " "
		if inZeaburPod(lookup) {
			t.Fatalf("accepted missing %s", key)
		}
		env[key] = value
	}
	env["ZEABUR"] = "false"
	if inZeaburPod(lookup) {
		t.Fatal("accepted disabled runtime")
	}
	route := func(raw [4]byte) string {
		return fmt.Sprintf("eth0\t00000000\t%08X\t0003\t0\t0\t0\t00000000\t0\t0\t0\n", binary.NativeEndian.Uint32(raw[:]))
	}
	good := route([4]byte{10, 42, 0, 1})
	for name, input := range map[string]string{
		"empty": "", "unrelated": "eth0 00002A0A 00000000 0001 0 0 0 00FFFFFF",
		"not pod":   strings.Replace(good, "eth0", "en0", 1),
		"ambiguous": good + good, "public": route([4]byte{203, 0, 113, 1}),
		"local": route([4]byte{127, 0, 0, 1}), "malformed": "eth0 00000000 zz",
		"down": strings.Replace(good, "0003", "0002", 1), "reject": strings.Replace(good, "0003", "0203", 1),
		"read error": good + strings.Repeat("x", 1<<18),
	} {
		if got := podGateway(strings.NewReader(input)); got != "" {
			t.Errorf("%s accepted %s", name, got)
		}
	}
	body := "Iface Destination Gateway Flags RefCnt Use Metric Mask MTU Window IRTT\n" + good + "eth0 00000000 00000000 0001 0 0 0 00000080\n" + "eth0 00002A0A 00000000 0001 0 0 0 00FFFFFF"
	if got := podGateway(strings.NewReader(body)); got != testBridge {
		t.Fatalf("gateway %q", got)
	}
}

func TestClientIPConfiguredTrustPrecedesZeabur(t *testing.T) {
	const customer = "203.0.113.37"
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name                           string
		list                           []string
		gateway, peer, xff, real, want string
	}{
		{"Auto", nil, testBridge, testBridge, customer, "", customer},
		{"Nearest", nil, testBridge, testBridge, "192.0.2.5, " + customer, "", customer},
		{"NoMetadata", nil, "", testBridge, customer, "", testBridge},
		{"PlainRequest", nil, testBridge, testBridge, "", "", testBridge},
		{"RealOnly", nil, testBridge, testBridge, "", customer, testBridge},
		{"OtherPod", nil, testBridge, "10.42.0.18", customer, customer, "10.42.0.18"},
		{"Disable", []string{}, testBridge, testBridge, customer, customer, testBridge},
		{"DifferentList", []string{"192.0.2.1"}, testBridge, testBridge, customer, customer, testBridge},
		{"ExistingMultiHop", []string{"10.42.0.1", "192.0.2.0/24"}, testBridge, testBridge, customer + ", 192.0.2.4", "", customer},
		{"ExistingSingle", []string{testBridge}, "", testBridge, "", customer, customer},
		{"Malformed", nil, testBridge, testBridge, "invalid", "", testBridge},
		{"Loopback", nil, testBridge, testBridge, "::1", "", testBridge},
		{"IPv6", nil, testBridge, testBridge, "2001:0db8:0:0:0:0:0:10", "", "2001:db8::10"},
		{"Mapped", nil, testBridge, testBridge, "::ffff:" + customer, "", customer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := gin.New()
			trust := configureTrustedProxies(e, tc.list, func() string {
				if tc.list != nil {
					t.Fatal("manual settings ran discovery")
				}
				return tc.gateway
			})
			if trust.changed(tc.list) {
				t.Fatal("unexpected restart")
			}
			e.GET("/", func(c *gin.Context) { c.String(200, logging.ResolveClientIP(c)) })
			in := httptest.NewRequest(http.MethodGet, "/", nil)
			in.RemoteAddr = tc.peer + ":39101"
			if tc.xff != "" {
				in.Header.Set("X-Forwarded-For", tc.xff)
			}
			if tc.real != "" {
				in.Header.Set("X-Real-IP", tc.real)
			}
			out := httptest.NewRecorder()
			e.ServeHTTP(out, in)
			if out.Body.String() != tc.want {
				t.Fatalf("got %q want %q", out.Body.String(), tc.want)
			}
		})
	}
}

// A self-hosted proxy may reach CPA through a single container bridge. Only
// that explicitly configured peer can supply the address captured for Usage.
func TestSelfHostedClientIPInUsage(t *testing.T) {
	t.Setenv("ZEABUR", "")
	const client = "203.0.113.24"
	const neighbor = "10.42.0.2"
	for _, tc := range []struct {
		name       string
		trust      config.TrustedProxyList
		peer, want string
	}{
		{"direct", nil, testBridge, testBridge},
		{"bridge", config.TrustedProxyList{testBridge}, testBridge, client},
		{"other peer", config.TrustedProxyList{testBridge}, neighbor, neighbor},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestServerWithConfig(t, func(cfg *config.Config) {
				cfg.TrustedProxies = tc.trust
				cfg.UsageStatisticsEnabled = true
			})
			history := usage.NewRequestStatistics()
			s.engine.Any("/test-usage-source", func(c *gin.Context) {
				ctx, finish := s.handlers.GetContextWithCancel(nil, c, c.Request.Context())
				defer finish()
				history.Record(ctx, coreusage.Record{Model: "fixture", Detail: coreusage.Detail{TotalTokens: 1}})
				c.Status(http.StatusOK)
			})
			for _, method := range []string{http.MethodPost, http.MethodGet} {
				in := httptest.NewRequest(method, "/test-usage-source", nil)
				in.RemoteAddr = tc.peer + ":39001"
				in.Header.Set("X-Forwarded-For", client)
				in.Header.Set("X-Real-IP", client)
				if method == http.MethodGet {
					in.Header.Set("Connection", "Upgrade")
					in.Header.Set("Upgrade", "websocket")
				}
				out := httptest.NewRecorder()
				s.engine.ServeHTTP(out, in)
				if out.Code != http.StatusOK {
					t.Fatalf("unexpected %s status %d", method, out.Code)
				}
			}
			page := history.Details(usage.DetailQuery{ClientIP: tc.want, Limit: 5})
			if page.Total != 2 || len(page.Items) != 2 {
				t.Fatalf("expected both requests to use %s, got %d", tc.want, len(page.Items))
			}
		})
	}
}

// Requests share one CNI peer. Management restrictions, usage and HTTP access
// lines must each follow the source chosen on entry, including on a retry.
func TestZeaburClientIPAcrossManagementUsageAndAccessLogs(t *testing.T) {
	t.Setenv("MANAGEMENT_PASSWORD", "synthetic-management")
	t.Setenv("ZEABUR", "")
	var policy proxyTrust
	s := newTestServerWithConfigAndOptions(t, func(cfg *config.Config) {
		cfg.RemoteManagement.AllowRemote = true
		cfg.UsageStatisticsEnabled = true
	}, WithEngineConfigurator(func(e *gin.Engine) {
		policy = configureTrustedProxies(e, nil, sampleGateway)
	}))
	s.startupProxyTrust = policy
	const a = "198.51.100.30"
	const b = "203.0.113.37"
	const check = "/v0/management/network/client-ip"
	send := func(ip string, authorised bool, path string) *httptest.ResponseRecorder {
		t.Helper()
		in := httptest.NewRequest("GET", path, nil)
		in.RemoteAddr = testBridge + ":39901"
		in.Header.Set("X-Forwarded-For", ip)
		if authorised {
			in.Header.Set("X-Management-Key", "synthetic-management")
		}
		out := httptest.NewRecorder()
		s.engine.ServeHTTP(out, in)
		return out
	}
	for i := 0; i < 5; i++ {
		if code := send(a, false, check).Code; code != http.StatusUnauthorized {
			t.Fatalf("missing header status %d", code)
		}
	}
	if code := send(a, true, check).Code; code != http.StatusForbidden {
		t.Fatalf("first user status %d", code)
	}
	out := send(b, true, check)
	var state struct {
		Peer    string `json:"peer_ip"`
		Client  string `json:"client_ip"`
		Auto    bool   `json:"zeabur_auto"`
		Listed  bool   `json:"peer_listed"`
		Restart bool   `json:"restart_required"`
	}
	if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &state) != nil || state.Client != b || state.Peer != testBridge || !state.Auto || !state.Listed || state.Restart {
		t.Fatalf("second user: %d %s", out.Code, out.Body.String())
	}
	if send(a, true, check).Code != 403 {
		t.Fatal("second user's success affected first user's restriction")
	}
	history := usage.NewRequestStatistics()
	s.engine.GET("/test-source", func(c *gin.Context) {
		// Simulate a downstream middleware rebuilding the request headers.
		c.Request.Header.Del("X-Forwarded-For")
		ctx, finish := s.handlers.GetContextWithCancel(nil, c, c.Request.Context())
		defer finish()
		history.Record(ctx, coreusage.Record{Model: "fixture", Detail: coreusage.Detail{TotalTokens: 1}})
		c.String(200, logging.ResolveClientIP(c))
	})
	logger := log.StandardLogger()
	previous := logger.Out
	level := logger.GetLevel()
	var access bytes.Buffer
	logger.SetOutput(&access)
	logger.SetLevel(log.InfoLevel)
	defer func() { logger.SetOutput(previous); logger.SetLevel(level) }()
	for _, ip := range []string{a, b} {
		if got := send(ip, false, "/test-source").Body.String(); got != ip {
			t.Fatalf("request address %q want %q", got, ip)
		}
		if !strings.Contains(access.String(), ip+" | GET") {
			t.Fatalf("missing client %s in access log %q", ip, access.String())
		}
		if page := history.Details(usage.DetailQuery{ClientIP: ip, Limit: 5}); page.Total != 1 || len(page.Items) != 1 || page.Items[0].ClientIP != ip {
			t.Fatalf("missing usage for %s", ip)
		}
	}
	if strings.Contains(access.String(), testBridge) {
		t.Fatal("gateway used in access log")
	}
	updated := *s.currentConfig()
	updated.TrustedProxies = []string{}
	if err := s.SetManagementConfig(&updated); err != nil {
		t.Fatal(err)
	}
	out = send(b, true, check)
	if out.Code != 200 || json.Unmarshal(out.Body.Bytes(), &state) != nil || !state.Restart || state.Client != b || !state.Auto {
		t.Fatalf("pending change should not change active IP: %d %s", out.Code, out.Body.String())
	}
	if !policy.changed([]string{}) || !policy.changed([]string{"192.0.2.1"}) {
		t.Fatal("stale active policy was not detected")
	}
}
