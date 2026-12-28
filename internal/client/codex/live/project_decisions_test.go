package live

import (
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
)

func TestLiveDecisionQuestions(t *testing.T) {
	const choice = `{"type":"choice","instructions":"Choose","choices":[{"value":false},{"value":"other","description":"Other"}]}`
	const score = `{"type":"score","name":"grade","instructions":[{"type":"input_json","data":{"count":1}},{"type":"input_text","text":"Score"}],"levels":[{"label":"low"},{"label":"high"}]}`
	const start = `{"type":"session.start","session":{"model":"gpt-live-1.2","delegation":{"type":"decisions","decisions":{"model":"demo","questions":[` + choice + `,` + score + `]}}}}`
	features := config.MultimediaConfig{LiveTools: true}
	src := projectSource{}
	if _, err := src.parseStart([]byte(start), features); err != nil {
		t.Fatal(err)
	}
	for _, problem := range []string{
		strings.Replace(choice, `false`, `null`, 1),
		strings.Replace(choice, `{"value":false},`, "", 1),
		strings.Replace(score, `"low"`, `true`, 1),
		strings.Replace(score, `{"label":"low"},`, strings.Repeat(`{"label":"low"},`, 10), 1),
		`{"type":"predicate","instructions":[]}`,
		`{"type":"predicate","instructions":null}`,
		`{"type":"predicate","instructions":"test","model":"other"}`,
	} {
		if _, err := src.parseStart([]byte(strings.Replace(start, choice, problem, 1)), features); err == nil {
			t.Errorf("accepted invalid question %s", problem)
		}
	}
}

func TestLiveDecisionCommands(t *testing.T) {
	policy := livePolicy{tools: true, kind: "decisions"}
	for _, event := range []string{
		`{"type":"decision.create","event_id":"first"}`,
		`{"type":"decision.item.create","item":{"type":"message","role":"user","content":[]}}`,
		`{"type":"decision.item.delete","item_id":"item_1","event_id":null}`,
	} {
		if !policy.allowsCommand([]byte(event), "demo", nil) || (livePolicy{}).allowsCommand([]byte(event), "", nil) {
			t.Errorf("unexpected permission for %s", event)
		}
	}
	for _, event := range []string{
		`{"type":"decision.create"}`,
		`{"type":"decision.create","event_id":"x","model":"other"}`,
		`{"type":"decision.item.create","item":null}`,
		`{"type":"decision.item.delete","item_id":""}`,
	} {
		if policy.allowsCommand([]byte(event), "demo", nil) {
			t.Errorf("accepted %s", event)
		}
	}
}
