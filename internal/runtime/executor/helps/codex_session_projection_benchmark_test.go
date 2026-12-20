package helps

import (
	"fmt"
	"strings"
	"testing"
)

func BenchmarkSessionMetadataProjection(b *testing.B) {
	for _, size := range []int{4096, 1 << 20, 10 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			payload := []byte(`{"input":"` + strings.Repeat("x", size) + `","client_metadata":{"thread_id":"thread","turn_id":"turn","count":9007199254740993}}`)
			defaults := CodexSessionIdentity{SessionID: "session", ThreadID: "thread", TurnID: "turn", WindowID: "window"}
			var empty CodexSessionIdentityHeaderSource
			b.SetBytes(int64(len(payload)))
			b.ReportAllocs()
			for b.Loop() {
				out, _, _, err := ProjectCodexSessionIdentity(payload, empty, empty, empty, defaults)
				if err != nil || len(out) < len(payload) {
					b.Fatalf("invalid projection: %v", err)
				}
			}
		})
	}
}

func BenchmarkExpandedTurnMetadata(b *testing.B) {
	payload := []byte(`{"input":"` + strings.Repeat("x", 1<<20) + `","model":"test-model"}`)
	headers := CodexSessionIdentityHeaderSource{TurnMetadata: `{"extra":"` + strings.Repeat("a", 8192) + `"}`}
	defaults := CodexSessionIdentity{SessionID: "session", TurnID: "turn"}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		out, _, _, err := ProjectCodexSessionIdentity(payload, headers, CodexSessionIdentityHeaderSource{}, CodexSessionIdentityHeaderSource{}, defaults)
		if err != nil || len(out) < len(payload)+8192 {
			b.Fatalf("missing turn metadata: %v", err)
		}
	}
}
