package executor

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func TestDevinRejectsCorruptConnectStream(t *testing.T) {
	text := appendDevinFieldBytes(nil, 3, []byte("partial"))
	usage := appendVarintField(nil, 2, 7)
	usage = appendVarintField(usage, 3, 3)
	first := helps.WrapConnectEnvelope(appendDevinFieldBytes(text, 7, usage))
	eos := func(body string) []byte {
		return helps.WrapConnectEnvelopeWithFlag(helps.ConnectFlagEndStream, []byte(body))
	}
	for _, tc := range []struct {
		name    string
		invalid []byte
	}{
		{"truncated data field", helps.WrapConnectEnvelope([]byte{0x1a, 0x03, 'x'})},
		{"incomplete trailer", eos(`{"error":{"code":"resource_exhausted"`)},
		{"wrong error type", eos(`{"error":"not an error object"}`)},
		{"null trailer", eos("null")},
	} {
		for _, partial := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/partial=%t", tc.name, partial), func(t *testing.T) {
				var buf bytes.Buffer
				if partial {
					buf.Write(first)
				}
				buf.Write(tc.invalid)
				buf.Write(helps.WrapConnectEnvelope(appendDevinFieldBytes(nil, 3, []byte("after corruption"))))
				buf.Write(eos("{}"))
				check := func(err error) {
					t.Helper()
					var truncated devinTruncatedStreamError
					var transient devinTransientStreamError
					if partial && !errors.As(err, &truncated) || !partial && !errors.As(err, &transient) {
						t.Errorf("unexpected frame outcome: %v", err)
					}
				}
				result, log, err := consumeDevinFramesToInteractions(bytes.NewReader(buf.Bytes()), "devin/swe-2", "swe-2-high")
				check(err)
				if len(result) != 0 {
					t.Error("corrupt response returned as success")
				}
				if partial && (log == nil || log.Usage == nil || log.Usage.CompletionTokens != 3) {
					t.Error("lost usage before corruption")
				}

				out := make(chan core.StreamChunk, 32)
				e := &DevinExecutor{}
				e.streamDevinFrames(t.Context(), &buf, core.Request{Model: "devin/swe-2"}, core.Options{SourceFormat: translator.FormatInteractions}, "swe-2-high", translator.FormatInteractions, nil, out)
				close(out)
				var failure error
				for chunk := range out {
					if chunk.Err != nil {
						failure = chunk.Err
					}
					if strings.Contains(string(chunk.Payload), "interaction.completed") || strings.Contains(string(chunk.Payload), "after corruption") {
						t.Error("continued streaming after corruption")
					}
				}
				check(failure)
			})
		}
	}
}
