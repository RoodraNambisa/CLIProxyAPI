package executor

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

func TestServiceTierPolicyWire(t *testing.T) {
	for _, transport := range []string{"http", "stream", "websocket", "websocket-stream", "websocket-http-fallback", "compact"} {
		for _, source := range []translator.Format{translator.FormatOpenAI, translator.FormatOpenAIResponse, translator.FormatCodex} {
			if transport == "compact" && source == translator.FormatOpenAI {
				continue
			}
			t.Run(transport+"/"+source.String(), func(t *testing.T) {
				cfg := &config.Config{}
				cfg.Routing.ServiceTierPolicy = "force-fast"
				cfg.Routing.PriorityOverrides = []config.RoutingPriorityOverride{{Priority: -5, ServiceTierPolicy: "allow-client"}}
				cfg.Payload.Override = []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "*"}}, Params: map[string]any{"service_tier": "priority", "keep_param": 7}}}
				for _, tc := range []struct{ credential, model, want string }{
					{"", "", "flex"}, {"default-fast", "", "flex"}, {"force-standard", "", "default"}, {"force-fast", "force-standard", "default"}, {"allow-client", "force-fast", "priority"},
				} {
					body := testCodexRequestControlsWire(t, source, transport, []byte(`{"service_tier":"flex","input":[],"messages":[{"role":"user","content":"hi"}]}`), false, cfg, func(a *coreauth.Auth, r *core.Request, o *core.Options) {
						a.Attributes["priority"] = "-5"
						a.Metadata = map[string]any{"service-tier-policy": tc.credential, "service-tier-models": map[string]any{"gpt-6-astra": tc.model}}
						r.Model = "gpt-6-astra(high)"
					})
					if gjson.GetBytes(body, "service_tier").String() != tc.want || gjson.GetBytes(body, "keep_param").Int() != 7 {
						t.Fatalf("%+v: %s", tc, body)
					}
				}
			})
		}
	}
}

func TestServiceTierPolicyOpenAIChannelWire(t *testing.T) {
	received := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		received <- gjson.GetBytes(raw, "service_tier").String()
		if gjson.GetBytes(raw, "stream").Bool() {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"choices\":[]}\n\ndata: [DONE]\n\n")
		} else {
			_, _ = fmt.Fprint(w, `{"choices":[]}`)
		}
	}))
	defer server.Close()
	cfg := &config.Config{}
	cfg.OpenAICompatibility = []config.OpenAICompatibility{{ServiceTierSettings: config.ServiceTierSettings{ServiceTierModels: map[string]string{"actual": "force-fast"}}, APIKeyEntries: []config.OpenAICompatibilityAPIKey{
		{APIManagement: config.APIManagement{CredentialID: "child-1"}},
		{APIManagement: config.APIManagement{CredentialID: "child-2"}, ServiceTierSettings: config.ServiceTierSettings{ServiceTierPolicy: "force-standard"}},
	}}}
	cfg.IndexAPICredentials()
	ex := NewOpenAICompatExecutor("fixture", cfg)
	for _, stream := range []bool{false, true} {
		for id, want := range map[string]string{"child-1": "priority", "child-2": "default"} {
			a := &coreauth.Auth{ID: id, Provider: "fixture", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "mock", "config_id": id}}
			r := core.Request{Model: "actual", Payload: fmt.Appendf(nil, `{"model":"alias","stream":%t,"messages":[],"service_tier":"flex"}`, stream)}
			o := core.Options{OriginalRequest: r.Payload, SourceFormat: translator.FormatOpenAI, Stream: stream}
			if stream {
				resp, err := ex.ExecuteStream(t.Context(), a, r, o)
				if err != nil {
					t.Fatal(err)
				}
				for chunk := range resp.Chunks {
					if chunk.Err != nil {
						t.Fatal(chunk.Err)
					}
				}
			} else if _, err := ex.Execute(t.Context(), a, r, o); err != nil {
				t.Fatal(err)
			}
			if got := <-received; got != want {
				t.Errorf("%s stream=%t: got %q want %q", id, stream, got, want)
			}
		}
	}
}
