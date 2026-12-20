package openai

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/interfaces"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

// Text-only clients can replay full history without assistant items or IDs.
// Do not collapse intentional repeats inside that authoritative input.
func TestResponsesFullReplayAfterBoundary(t *testing.T) {
	for _, mode := range []string{"interrupted", "parent_missing", "upstream_missing", "both"} {
		t.Run(mode, func(t *testing.T) {
			f := newSteeringUsageFixture(t, false, 12, "raw", `{"type":"response.create","model":"gpt-5.4","input":[{"role":"user","content":"first"}]}`)
			defer f.closeAndWait()
			f.forward(`{"type":"response.completed","response":{"id":"r1","status":"completed","output":[]}}`)
			if mode != "parent_missing" {
				f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"r1","input":[{"role":"user","content":"second"}]}`)
				f.read(f.upstream, "response.create")
				if mode == "upstream_missing" {
					f.send(f.upstream, `{"type":"error","status":400,"error":{"code":"previous_response_not_found","message":"full input required","type":"invalid_request_error"}}`)
					f.read(f.client, "error")
				} else {
					f.forward(`{"type":"response.created","response":{"id":"r2","output":[]}}`)
					f.interruptResponse("r2", 3)
				}
			}
			if mode == "parent_missing" || mode == "both" {
				f.send(f.client, `{"type":"response.create","model":"gpt-5.4","previous_response_id":"unknown","input":[]}`)
				f.read(f.client, "error")
			}
			f.send(f.client, `{"type":"response.create","model":"gpt-5.4","input":[{"role":"user","content":"first"},{"role":"user","content":"second"},{"role":"user","content":"second"}]}`)
			if mode == "upstream_missing" {
				old := f.upstream
				select {
				case f.upstream = <-f.peers:
					_ = old.Close()
				case <-time.After(3 * time.Second):
					t.Fatal("expected a new upstream after rejection")
				}
			}
			received := f.read(f.upstream, "response.create")
			input := gjson.Get(received, "input")
			if input.Get("#").Int() != 3 || input.Get("0.content").Str != "first" || input.Get("1.content").Str != "second" || input.Get("2.content").Str != "second" || gjson.Get(received, "previous_response_id").Exists() {
				t.Fatalf("changed replay: %s", input.Raw)
			}
			f.forward(`{"type":"response.created","response":{"id":"after"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"after","status":"completed","output":[]}}`)
			if mode == "interrupted" {
				for i := 0; i < 3; i++ {
					select {
					case r := <-f.stats.events:
						if i == 2 && (r.Execution.WSTransfer != core.WSTransferClientReplay || r.Execution.WSRecoveryReason != core.WSRecoveryReasonInterrupted) {
							t.Fatalf("bad recovery %+v", r.Execution)
						}
					case <-time.After(3 * time.Second):
						t.Fatal("missing usage")
					}
				}
			}
			// With recovery complete, ordinary deltas without explicit IDs still append.
			f.send(f.client, `{"type":"response.create","model":"gpt-5.4","input":[{"role":"user","content":"second"}]}`)
			if gjson.Get(f.read(f.upstream, "response.create"), "input.#").Int() != 4 {
				t.Fatal("replay mode leaked across a successful response")
			}
			f.forward(`{"type":"response.created","response":{"id":"last"}}`)
			f.forward(`{"type":"response.completed","response":{"id":"last","status":"completed","output":[]}}`)
		})
	}
}

func TestResponsesFullReplayPreservesOrdinaryRepeatedMessages(t *testing.T) {
	for _, kind := range []string{"response.create", "response.append"} {
		raw := []byte(fmt.Sprintf(`{"type":%q,"model":"m","input":[{"role":"user","content":"repeat"}]}`, kind))
		out, _, failure := normalizeResponsesWebsocketRequestWithContext(raw, raw, []byte("[]"), "parent", false)
		if failure != nil || gjson.GetBytes(out, "input.#").Int() != 2 {
			t.Fatalf("intentional repeat dropped for %s", kind)
		}
	}
}

func TestResponsesReplayRequiresStructuredReason(t *testing.T) {
	for _, reason := range []string{`previous_response_not_found: not a code`, `{"error":{"message":"previous_response_not_found"}}`, `{"error":{"code":"other"}}`} {
		c := &responsesWebsocketConversation{}
		c.observeReplayRequest(&interfaces.ErrorMessage{StatusCode: 400, Error: errors.New(reason)})
		if c.replayReason != 0 {
			t.Fatal("an unrelated error discarded the committed transcript")
		}
	}
}

func TestResponsesReplayRejectsAmbiguousAppend(t *testing.T) {
	c := &responsesWebsocketConversation{lastRequest: []byte(`{"model":"m","input":[{"role":"user","content":"stale"}]}`), lastResponseID: "old", replayReason: core.WSRecoveryReasonInterrupted}
	if _, _, err := (&responsesSocket{}).normalize([]byte(`{"type":"response.append","input":[]}`), c, true); err == nil {
		t.Fatal("appended to a stale response without an explicit parent")
	}
}

func TestResponsesReplayMatchesClientErrorEnvelopes(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       bool
	}{
		{"direct", `{"code":"previous_response_not_found"}`, true},
		{"event", `{"error":{"code":"previous_response_not_found"}}`, true},
		{"response", `{"response":{"error":{"code":"previous_response_not_found"}}}`, true},
		{"wrapped", `{"body":{"error":{"code":"previous_response_not_found"}}}`, true},
		{"single", `[{"error":{"code":"previous_response_not_found"}}]`, true},
		{"ambiguous", `[{"code":"previous_response_not_found"},{"code":"other"}]`, false},
		{"conflict", `{"error":{"code":"other"},"response":{"error":{"code":"previous_response_not_found"}}}`, false},
		{"malformed", `{"error":{"code":"previous_response_not_found"}}!`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &responsesWebsocketConversation{}
			c.observeReplayRequest(&interfaces.ErrorMessage{StatusCode: 400, Error: errors.New(tc.body)})
			if got := c.replayReason == core.WSRecoveryReasonParentMissing; got != tc.want {
				t.Fatalf("requested replay: %v want %v", got, tc.want)
			}
		})
	}
}

func TestResponsesInterruptedAppendNeedsInput(t *testing.T) {
	if _, _, failure := (&interruptedResponse{}).normalize([]byte(`{"type":"response.append","model":"m","previous_response_id":"r"}`), true); failure == nil || failure.StatusCode != 400 {
		t.Fatal("invalid append must not become an empty generation")
	}
}
