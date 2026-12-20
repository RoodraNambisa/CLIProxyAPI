package openai

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/tidwall/gjson"
)

// Measure the normalization and retained snapshot, not the upstream latency.
// The same logical next turn can arrive with an explicit parent or as a full replay.
func BenchmarkResponsesInterruptContinuation(b *testing.B) {
	for _, length := range []int{1024, 1 << 20, 10 << 20} {
		history := strings.Repeat("x", length)
		previous := []byte(`{"model":"fixture","input":[{"role":"user","content":"prior"}]}`)
		delta := []byte(`{"type":"response.create","model":"fixture","previous_response_id":"interrupted","input":[{"role":"user","content":"next"}]}`)
		full := []byte(`{"type":"response.create","model":"fixture","input":[{"role":"user","content":"prior"},{"role":"user","content":"` + history + `"},{"role":"user","content":"next"}]}`)
		for _, mode := range []string{"normal", "delta", "full"} {
			b.Run(fmt.Sprintf("%s/%d", mode, length), func(b *testing.B) {
				c := &responsesWebsocketConversation{lastRequest: previous, lastResponseID: "prior", lastResponseOutput: []byte("[]")}
				socket := &responsesSocket{}
				regular := bytes.Replace(delta, []byte("interrupted"), []byte("prior"), 1)
				parent := interruptedResponse{id: "interrupted", model: "fixture", scope: c.scope.Key(), binding: core.WebsocketBinding{AuthID: "a", InstanceID: "v1"}}
				if mode != "normal" {
					c.replayReason = core.WSRecoveryReasonInterrupted
				}
				var sent int
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					switch mode {
					case "normal":
						out, _, err := socket.normalize(regular, c, true)
						if err != nil {
							b.Fatal(err.Error)
						}
						sent = len(out)
					case "delta":
						out, _, err := normalizeInterruptedResponse(parent.withModel(delta), parent.matches(c, delta, "a", "v1", nil))
						if err != nil {
							b.Fatal(err.Error)
						}
						sent = len(out)
					case "full":
						out, _, err := socket.normalize(full, c, false)
						if err != nil {
							b.Fatal(err.Error)
						}
						sent = len(out)
					}
				}
				b.ReportMetric(float64(sent), "payload-B/op")
			})
		}
	}
}

func TestWebsocketLargeEnvelopeMatchesSmallRequestEdits(t *testing.T) {
	for _, length := range []int{0, 940, 1024, 32768, 1 << 20} {
		for _, inputFirst := range []bool{true, false} {
			array := `[ {"role":"user", "content":"` + strings.Repeat("x", length) + `"}, {"type":"function_call_output","call_id":"f","output":"[]"} ]`
			fields := `"type":"response.create", "stream":false,"previous_response_id":"p","opaque":9007199254740993`
			request := `{` + fields + `,"input":` + array + `}`
			if inputFirst {
				request = `  {"input":` + array + `,` + fields + `}`
			}
			for _, drop := range []bool{false, true} {
				previous := []byte(`{"instructions":"inherited","model":"fixture"}`)
				raw := []byte(request)
				got := normalizeWebsocketEnvelope(raw, previous, gjson.Get(request, "input"), drop)
				want := editResponseEnvelope(bytes.Clone(raw), previous, drop)
				if !bytes.Equal(got, want) || !bytes.Contains(got, []byte(array)) || !bytes.Contains(got, []byte(`"instructions":"inherited"`)) {
					t.Fatalf("envelope changed: len=%d first=%t drop=%t", length, inputFirst, drop)
				}
				got[0] = '!'
				if string(raw) != request {
					t.Fatal("outgoing body aliases the client's request")
				}
			}
		}
	}
}
