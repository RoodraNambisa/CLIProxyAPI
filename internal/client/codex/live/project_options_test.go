package live

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/tidwall/gjson"
)

func TestProjectLiveBothModels(t *testing.T) {
	for _, codex := range []bool{false, true} {
		h, _, id := publicLiveFixture(t, false, func(w http.ResponseWriter, r *http.Request) {
			c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer closeRealtimeSocket(c)
			_, raw, err := c.ReadMessage()
			if err != nil {
				t.Error(err)
				return
			}
			model := gjson.GetBytes(raw, "session.model").Str
			_ = c.WriteMessage(websocket.TextMessage, []byte(strings.ReplaceAll(projectAck, "gpt-live-1.2", model)))
			_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"session.closed","usage":{"seconds":3}}`))
		}, func(cfg *config.Config) {
			if codex {
				enableCodexProjectFixture(cfg)
				cfg.CodexKey[0].Models = append(cfg.CodexKey[0].Models, config.CodexModel{Name: auth.OpenAILiveVoiceModel})
			} else {
				cfg.OpenAICompatibility[0].Models = append(cfg.OpenAICompatibility[0].Models, config.OpenAICompatibilityModel{Name: auth.OpenAILiveVoiceModel})
			}
		})
		a, _ := h.manager.GetByID(id)
		registry.GetGlobalRegistry().RegisterClient(id, a.ExecutionProvider(), []*registry.ModelInfo{{ID: auth.OpenAILiveModel}, {ID: auth.OpenAILiveVoiceModel}})
		h.manager.RefreshSchedulerEntry(id)
		for _, model := range []string{auth.OpenAILiveVoiceModel, auth.OpenAILiveModel} {
			c := openProjectSocket(t, h, "")
			projectWrite(t, c, `{"type":"session.start","session":{"model":"`+model+`"}}`)
			if first := projectRead(t, c); gjson.Get(first, "session.model").Str != model {
				t.Fatalf("wrong model %s: %s", model, first)
			}
			if gjson.Get(projectRead(t, c), "type").Str != "session.closed" {
				t.Fatal("missing final event")
			}
			closeRealtimeSocket(c)
		}
	}
}
func TestPublicLiveStartupOptions(t *testing.T) {
	session := `{"model":"gpt-live-1.1","input":[{"role":"user","content":[]}],"delegation":{"type":"client"},"speech_eagerness":"high","safety_identifier":"test","store":false,"wake_policy":{"type":"speech","vad_threshold":0.4},"audio":{"output":{"gain_db":-12}},"client":{"data_channel":{"allowed_client_events":["session.close"],"allowed_server_events":[{"type":"response.event","response_event":"response.done"}]}}}`
	body, _ := marshalLiveSession(json.RawMessage(session), "v=0")
	p, err := parseLiveSession(body)
	if err != nil || p.model != auth.OpenAILiveVoiceModel || p.delegation != "" {
		t.Fatalf("valid voice options: %v", err)
	}
	for _, pair := range [][2]string{{"0.4", "2"}, {"-12", "-13"}, {`"high"`, `"other"`}, {`"response.event"`, `"session.closed"`}, {`"session.close"`, `""`}, {`"store":false`, `"store":"yes"`}} {
		if _, err := parseLiveSession(bytes.Replace(body, []byte(pair[0]), []byte(pair[1]), 1)); err == nil {
			t.Errorf("accepted %s", pair[1])
		}
	}
}
func TestPublicLiveVoiceRejectsVideoBeforeDial(t *testing.T) {
	h, _, _ := publicLiveFixture(t, false, func(http.ResponseWriter, *http.Request) { t.Error("unwanted offer") })
	peer := localMediaPeer(t, localVideoAPI(t, "1"))
	localMediaTrack(t, peer)
	localVideoTrack(t, peer, "1")
	body := bytes.Replace(publicLiveBody(t, localMediaDescription(t, peer, true)), []byte(auth.OpenAILiveModel), []byte(auth.OpenAILiveVoiceModel), 1)
	c, w := publicLiveRequest(t.Context(), body)
	h.HandleLiveSession(c)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "live_video_unsupported") {
		t.Fatal(w.Code, w.Body.String())
	}
}
