package logpreview

import (
	"bytes"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"unsafe"
)

// Mirrors the caller's per-worker reservation when total memory is ample.
func workerScratch(size int) int64 {
	return min(12<<20, max(32<<10, 4*int64(size)+(8<<10)))
}

func requireWorkspaceGap(t *testing.T, data []byte, kind string, budget int64) {
	t.Helper()
	got, why := OwnedBodyBounded(data, kind, budget)
	if got != nil || why != "workspace_limit" {
		t.Fatalf("budget %d returned %d bytes, reason %q", budget, len(got), why)
	}
}

func TestOwnedBodyBoundedDenseEdits(t *testing.T) {
	// The input and its redacted output are exactly the same length. The
	// original 1 MiB packet reservation alone cannot cover the edit list.
	const count = 21000
	raw := "[" + strings.TrimSuffix(strings.Repeat(`{"key":"0123456789"},`, count), ",") + "]"
	src := []byte(raw)
	src = src[:len(src):len(src)]
	if len(src) != 441001 {
		t.Fatalf("unexpected fixture size %d", len(src))
	}
	requireWorkspaceGap(t, src, "application/json", (1<<20)/8)
	got, why := OwnedBodyBounded(src, "application/json", workerScratch(len(src)))
	if why != "" || len(got) != len(src) || cap(got) != len(got) || bytes.Count(got, quotedMask) != count || string(src) != raw {
		t.Fatalf("dense edits: len %d, cap %d, reason %q", len(got), cap(got), why)
	}
}

func TestOwnedBodyBoundedOutputAndOwnership(t *testing.T) {
	const kind = "application/json"
	const limit = 32 << 10
	plain := []byte(`{"ok":true}`)
	got, why := OwnedBodyBounded(plain, kind, limit)
	if why != "" || len(got) == 0 || &got[0] != &plain[0] {
		t.Fatalf("unchanged owned input not reused: %q", why)
	}
	spare := make([]byte, len(plain), 10*len(plain))
	copy(spare, plain)
	got, why = OwnedBodyBounded(spare, kind, limit)
	if why != "" || !bytes.Equal(got, plain) || cap(got) != len(plain) || &got[0] == &spare[0] {
		t.Fatalf("retained oversized backing store: %q", why)
	}
	// Twelve one-digit values expand by 132 bytes. The caller can cover
	// four bytes from unused input capacity, but three would be insufficient.
	raw := "[" + strings.TrimSuffix(strings.Repeat(`{"token":0},`, 12), ",") + "]"
	data := make([]byte, len(raw), len(raw)+4)
	copy(data, raw)
	requireWorkspaceGap(t, data[:len(data):len(data)+3], kind, limit)
	got, why = OwnedBodyBounded(data, kind, limit)
	if why != "" || len(got) != cap(data)+128 || cap(got) != len(got) || bytes.Count(got, quotedMask) != 12 {
		t.Fatalf("reserved output: len %d, cap %d, reason %q", len(got), cap(got), why)
	}
	clear(data)
	if !json.Valid(got) {
		t.Fatal("edited result aliases input")
	}
	if got, why = Body([]byte(raw), kind, false); why != "" || len(got) != len(raw)+132 {
		t.Fatal("Body inherited the packet output limit")
	}
	for _, n := range []int64{-1, 0, 1} {
		requireWorkspaceGap(t, []byte(`{"token":"`+canary+`"}`), kind, n)
	}
}

func TestOwnedBodyBoundedNestedAndSSE(t *testing.T) {
	text := strings.Repeat("normal message ", 16384)
	doc := `{"text":"` + text + `","secret":"` + canary + `"}`
	quoted, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	argument := `{"arguments":` + string(quoted) + `,"ok":true}`
	multiline := "event: response.completed\r\ndata: {\"text\":\"" + text + "\",\r\ndata: \"secret\":\"" + canary + "\"}\r\n\r\n"
	plain := strings.Repeat("data: "+strings.Repeat("normal text ", 5)+"\n", 1024) + "data: pass\ndata: word=" + canary + "\n\n"
	for _, tc := range []struct {
		name, kind, raw string
		small           int64
	}{
		{"decoded string", "application/json", `{"text":"` + text + `\nend"}`, 32 << 10},
		{"nested output", "ws", argument, int64(len(argument) + 8192)},
		{"nested re-quoting", "application/json", argument, int64(2*len(argument) + 8192)},
		{"prefixed JSON", "text/plain", "upstream: " + doc, 32 << 10},
		{"plain prefix", "text/plain", text + "Bearer " + canary, 32 << 10},
		{"encoded form", "application/x-www-form-urlencoded", "field=" + strings.Repeat("normal+text+", 16384), 32 << 10},
		{"form replacement", "application/x-www-form-urlencoded", "msg=" + strings.Repeat("long-text.", 4096) + " Bearer " + canary, 64 << 10},
		{"SSE lines", "text/event-stream", plain, 32 << 10},
		{"SSE join", "text/event-stream", multiline, 32 << 10},
		{"SSE rendered event", "text/event-stream", multiline, int64(len(multiline) + 8192)},
		{"SSE shared budget", "text/event-stream", multiline + multiline, int64(2*len(multiline) + 8192)},
		{"nested shared budget", "application/json", "[" + argument + "," + argument + "]", int64(3*len(argument) + 8192)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := []byte(tc.raw)
			requireWorkspaceGap(t, src, tc.kind, tc.small)
			want, why := Body(src, tc.kind, false)
			if why != "" || len(want) == 0 {
				t.Fatalf("fixture could not be previewed: %q", why)
			}
			got, why := OwnedBodyBounded(src, tc.kind, workerScratch(len(src)))
			if why != "" || !bytes.Equal(got, want) || string(src) != tc.raw {
				t.Fatalf("bounded preview changed: %d bytes, %q", len(got), why)
			}
			requireSafe(t, got)
		})
	}
}

func TestOwnedBodyBoundedKeyScopes(t *testing.T) {
	var b strings.Builder
	b.WriteString(`{"first":1,"child":{"first":2`)
	for i := 0; i < 2000; i++ {
		b.WriteString(`,"k` + strconv.Itoa(i) + `":0`)
	}
	b.WriteString(`},"last":true`)
	input := []byte(b.String() + "}")
	requireWorkspaceGap(t, input, "application/json", 16<<10)
	if got, why := OwnedBodyBounded(input, "application/json", 256<<10); why != "" || !bytes.Equal(got, input) {
		t.Fatalf("sibling key scope: %q", why)
	}
	duplicate := []byte(b.String() + `,"f\u0069rst":3}`)
	if got, why := OwnedBodyBounded(duplicate, "application/json", 256<<10); got != nil || why != "duplicate_key" {
		t.Fatalf("lost parent key after popping child: %q", why)
	}
}

func TestWorkspaceChargesGrowthAndDeferredMasks(t *testing.T) {
	size := int64(unsafe.Sizeof(edit{}))
	w := workspace{left: 3*size - 1}
	p := preview{workspace: &w}
	p.replace(0, 1, mask)
	memberSpan{start: 2, end: 3, first: 1, last: 1}.hide(&p)
	if !p.full || w.left >= 0 || cap(p.edits) != 1 {
		t.Fatal("insertion bypassed old and new array charges")
	}
	const pairs = `{"v\u0061lue":"` + canary + `","Value":"` + canary + `","VALUES":"` + canary + `","values":"` + canary + `","n\u0061me":"Cook\u0069e"}`
	got, why := OwnedBodyBounded([]byte(pairs), "ws", 32<<10)
	// The Cookie label itself also matches the diagnostic text rule.
	if why != "" || bytes.Count(got, quotedMask) != 5 || !json.Valid(got) {
		t.Fatalf("deferred masks: %q (%q)", got, why)
	}
	requireSafe(t, got)
}

func TestWorkspaceStringParity(t *testing.T) {
	w := workspace{left: 32 << 10}
	j := jsonWalk{preview: &preview{workspace: &w}}
	for _, raw := range []string{
		`"a\tb\rc\nd\be\f\"\\\/"`, `"\u0000\u001f\u00e9\u65e5\u672c\u8a9e"`,
		`"\uD83D\ude00 \u2028\u2029 <a&b> 你好"`, `"\ud7ff\ue000\uffff\udbff\udfff"`,
	} {
		var str string
		if err := json.Unmarshal([]byte(raw), &str); err != nil {
			t.Fatal(err)
		}
		decoded := j.decode([]byte(raw), true)
		want, _ := json.Marshal(str)
		if string(decoded) != str || !bytes.Equal(w.quote(decoded), want) {
			t.Errorf("string differs from encoding/json: %s", raw)
		}
	}
	for _, raw := range []string{`"\ud800"`, `"\ud800\ud800"`, `"\udc00\ud800"`, `"\ud800\u0041"`, `"\uFFFD\ud83d\ude00"`} {
		if got, why := OwnedBodyBounded([]byte(raw), "ws", 32<<10); got != nil || why != "invalid_json" {
			t.Errorf("ambiguous string accepted: %s (%s)", raw, why)
		}
	}
}

func BenchmarkOwnedBodyBounded(b *testing.B) {
	ordinary := `{"role":"user","content":"` + strings.Repeat("ordinary message ", 150) + `"}`
	mixed := `{"Type":"response.output_text.delta","OrdinaryLongFieldNameWithMoreThan32Bytes":"` + strings.Repeat("L", 64) + ` \u0021"}`
	dense := "[" + strings.TrimSuffix(strings.Repeat(`{"key":"0123456789"},`, 21000), ",") + "]"
	for _, tc := range []struct {
		name, kind, raw, want string
		budget                int64
	}{
		{"base64", "application/json", `{"data":"data:image/png;base64,` + strings.Repeat("A", 4<<20) + `","ok":true}`, "", 12 << 20},
		{"ordinary", "application/json", "[" + strings.Repeat(ordinary+",", 1024) + ordinary + "]", "", 12 << 20},
		{"mixed", "application/json", "[" + strings.Repeat(mixed+",", 4096) + mixed + "]", "", 32 << 10},
		{"events", "text/event-stream", strings.Repeat("data: "+mixed+"\n\n", 512), "", 32 << 10},
		{"denseLimited", "application/json", dense, "workspace_limit", 128 << 10},
		{"dense", "application/json", dense, "", workerScratch(len(dense))},
	} {
		b.Run(tc.name, func(b *testing.B) {
			src := []byte(tc.raw)
			b.ReportAllocs()
			for b.Loop() {
				got, why := OwnedBodyBounded(src, tc.kind, tc.budget)
				if why != tc.want || (why == "") != (len(got) > 0) {
					b.Fatalf("size %d, reason %q", len(got), why)
				}
			}
		})
	}
}

func TestWorkspaceFormParity(t *testing.T) {
	src := make([]byte, 256)
	for i := range src {
		src[i] = byte(i)
	}
	want := url.QueryEscape(string(src))
	w := workspace{left: 2 * int64(len(want))}
	encoded := w.encodeForm(src)
	if string(encoded) != want || !bytes.Equal(w.decodeForm(encoded), src) || w.left != 0 {
		t.Fatal("form encoding or byte reservation differs from net/url")
	}
	requireWorkspaceGap(t, []byte("a=%41"), "application/x-www-form-urlencoded", 2)
	for _, bad := range []string{"a=%", "a=%A", "a=%G0", "a=%0/", "%GG=b", "a=%00"} {
		if got, why := OwnedBodyBounded([]byte(bad), "application/x-www-form-urlencoded", 32<<10); got != nil || why != "invalid_form" {
			t.Fatalf("invalid form returned %q (%q)", got, why)
		}
	}
}

func TestOwnedBodyBoundedLargeFastPaths(t *testing.T) {
	const small = 32 << 10
	blob := []byte(`{"blob":"data:image/png;base64,` + strings.Repeat("A", 4<<20) + `","ok":true}`)
	got, why := OwnedBodyBounded(blob, "application/json", small)
	if why != "" || string(got) != `{"blob":"[REDACTED]","ok":true}` {
		t.Fatalf("base64: %d bytes, %q", len(got), why)
	}
	wrapped := []byte(strings.Repeat("data: "+strings.Repeat("A", 8192)+"\n", 256) + "\n")
	got, why = OwnedBodyBounded(wrapped, "text/event-stream", small)
	if why != "" || bytes.Count(got, []byte("data:")) != 256 || bytes.Contains(got, []byte("AAAA")) || !bytes.Contains(got, mask) {
		t.Fatalf("wrapped blob: %d bytes, %q", len(got), why)
	}
	message := `{"role":"user","content":"` + strings.Repeat("ordinary message ", 150) + `"}`
	src := []byte("[" + strings.Repeat(message+",", 1024) + message + "]")
	got, why = OwnedBodyBounded(src, "application/json", small)
	if why != "" || len(got) != len(src) || &got[0] != &src[0] {
		t.Fatalf("large ordinary JSON: %d bytes, %q", len(got), why)
	}
}

func TestOwnedBodyBoundedReusesEventBuffers(t *testing.T) {
	const frame = "event: response.output_text.delta\r\ndata: {\"Type\":\"response.output_text.delta\",\r\ndata: \"OrdinaryLongFieldNameWithMoreThan32Bytes\":\"normal\\ntext\"}\r\n\r\n"
	src := []byte(strings.Repeat(frame, 512))
	// Compare charged capacities directly. Runtime allocation counts include
	// encoding/json's scanner pool, which the race detector can evict.
	used := func(data []byte) int64 {
		w := workspace{left: 32 << 10}
		p := preview{workspace: &w, src: data}
		if why := p.sse(); why != "" || p.full || w.left < 0 || len(p.edits) != 0 {
			t.Fatalf("unchanged events: %q", why)
		}
		return (32 << 10) - w.left
	}
	if one, many := used(src[:len(frame)]), used(src); one != many {
		t.Fatalf("workspace grew from %d to %d for identical events", one, many)
	}
	if got, why := OwnedBodyBounded(src, "text/event-stream", 32<<10); why != "" || !bytes.Equal(got, src) {
		t.Fatalf("unchanged stream: %d bytes, %q", len(got), why)
	}
}

func TestOwnedBodyBoundedRepeatedInvalidDocuments(t *testing.T) {
	// Malformed embedded strings are normally masked locally. Repeated
	// syntax errors still spend the same workspace as valid embedded JSON.
	input := []byte("[" + strings.Repeat(`"{",`, 200) + `"["]`)
	requireWorkspaceGap(t, input, "application/json", 32<<10)
	if got, why := Body(input, "application/json", false); why != "" || bytes.Count(got, quotedMask) != 201 {
		t.Fatalf("Body lost local masks: %d, %q", len(got), why)
	}
	tooDeep := []byte(strings.Repeat("[", 10000) + strings.Repeat("]", 10000))
	if got, why := OwnedBodyBounded(tooDeep, "application/json", 32<<10); got != nil || why != "too_deep" {
		t.Fatalf("deep input: %q", why)
	}
	quoted := []byte(`{"note":"` + strings.Repeat(`\"{[`, 100) + `","ok":true}`)
	if got, why := OwnedBodyBounded(quoted, "application/json", 32<<10); why != "" || !json.Valid(got) {
		t.Fatalf("escaped delimiters counted as depth: %q", why)
	}
}
