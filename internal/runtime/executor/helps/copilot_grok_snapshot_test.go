package helps

import (
	"fmt"
	"strings"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps/copilot_fusion/applypatch"
)

func TestGrokFreeformSnapshotCompletion(t *testing.T) {
	for _, tc := range []struct {
		name, previous, input             string
		partial, closed, complete, failed bool
		tail                              string
	}{
		{"suffix", "a", `{"input":"a\uD83D\uDE00"}`, false, false, true, false, "😀"},
		{"truncated UTF-8", "", "{\"input\":\"x\xc3", true, false, false, false, "x"},
		{"truncated escape", "a", `{"input":"ab\u`, true, false, false, false, "b"},
		{"incomplete token limit", "ab", `{"input":"a`, true, false, false, false, ""},
		{"no closing brace", "a", `{"input":"abc"`, false, false, false, true, ""},
		{"duplicate property", "a", `{"input":"ab","input":"c"}`, true, false, false, true, ""},
		{"different prefix", "xyz", `{"input":"abc"}`, true, false, false, true, ""},
		{"after done", "xyz", `{"input":"xyz"}`, false, true, true, false, ""},
		{"extension after done", "xyz", `{"input":"xyz!"}`, false, true, false, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := grokStreamCall{input: tc.previous, closed: tc.closed}
			tail, complete, err := call.readSnapshot(tc.input, tc.partial)
			if tail != tc.tail || complete != tc.complete || (err != nil) != tc.failed {
				t.Fatalf("tail %q complete=%v err=%v", tail, complete, err)
			}
			if call.input != tc.previous+tc.tail {
				t.Fatal("the snapshot dropped or duplicated already emitted text")
			}
		})
	}
}

func BenchmarkGrokFreeformSnapshot(b *testing.B) {
	for _, size := range []int{256, 64 << 10, 1 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			input := strings.Repeat("abc\n", size/4)
			raw := applypatch.WrapInput(input)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				call := grokStreamCall{input: input[:size/2]}
				tail, complete, err := call.readSnapshot(raw, false)
				if err != nil || !complete || len(tail) != size/2 {
					b.Fatal("incorrect completion")
				}
			}
		})
	}
}
