package helps

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestSplitSSEDataEventsJoinsDataAcrossComments(t *testing.T) {
	input := "event: response.completed\r\ndata: {\"response\":{\"id\":\"a\",\r\n: keepalive\r\nid: transport-id\r\ndata: \"status\":\"completed\"},\"type\":\"response.completed\"}\r\n\r\n"
	scanner := bufio.NewScanner(strings.NewReader(input))
	scanner.Split(SplitSSEDataEvents)
	found := false
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data:") {
			data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if !gjson.Valid(data) {
				t.Fatalf("SSE data was split around a comment: %s", line)
			}
			found = gjson.Get(data, "type").Str == "response.completed"
		}
	}
	if scanner.Err() != nil || !found {
		t.Fatal("lost completed event")
	}
}

func TestSplitSSEDataEventsDoesNotJoinSeparateEvents(t *testing.T) {
	input := "data: {\"unfinished\":\n\ndata: {\"complete\":true}\n\n"
	scanner := bufio.NewScanner(strings.NewReader(input))
	scanner.Split(SplitSSEDataEvents)
	var lines []string
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "data:") {
			lines = append(lines, scanner.Text())
		}
	}
	if scanner.Err() != nil || len(lines) != 2 || lines[0] != `data: {"unfinished":` || lines[1] != `data: {"complete":true}` {
		t.Fatalf("combined or lost separate events: %v, %v", lines, scanner.Err())
	}
}

// Limit each read independently of Scanner's current buffer size.
type codexSSEChunks struct {
	io.Reader
	size int
}

func (r codexSSEChunks) Read(p []byte) (int, error) {
	return r.Reader.Read(p[:min(len(p), r.size)])
}

func readCodexSSETokens(body string, chunk, limit int, raw bool) ([]string, error) {
	scanner := bufio.NewScanner(codexSSEChunks{strings.NewReader(body), chunk})
	scanner.Buffer(nil, limit)
	scanner.Split(NewCodexSSESplitter(raw))
	var tokens []string
	for scanner.Scan() {
		tokens = append(tokens, scanner.Text())
	}
	return tokens, scanner.Err()
}

func TestCodexSSEScannerFragmentation(t *testing.T) {
	for _, tc := range []struct {
		input         string
		events, lines []string
	}{
		{"", nil, nil},
		{"\r\n\n\r\r\n", []string{"", "", "", ""}, []string{"\r\n", "\n", "\r", "\r\n"}},
		{"data:\r\n \tdata: [DONE]\r: ping\nlast", []string{"data:", " \tdata: [DONE]", ": ping", "last"}, []string{"data:\r\n", " \tdata: [DONE]\r", ": ping\n", "last"}},
		{"data: [\r\n: ping\rid: 2\ndata: \r\ndata: 1, \ndata: 2]\r\r", []string{"data: [1,2]", ""}, []string{"data: [\r\n", ": ping\r", "id: 2\n", "data: \r\n", "data: 1, \n", "data: 2]\r", "\r"}},
		{"data: {\n: ping\n\ndata: true\n", []string{"data: {", ": ping", "", "data: true"}, []string{"data: {\n", ": ping\n", "\n", "data: true\n"}},
		{"data: {\r\ndata: \"x\":1}", []string{`data: {"x":1}`}, []string{"data: {\r\n", `data: "x":1}`}},
		// EOF arrives separately after the last unterminated line.
		{"data: {", []string{"data: {"}, []string{"data: {"}},
		{"data: [\ndata: 1,\n: tail", []string{"data: [", "data: 1,", ": tail"}, []string{"data: [\n", "data: 1,\n", ": tail"}},
	} {
		for _, chunk := range []int{1, 2, 3, 7, 4096} {
			for _, raw := range []bool{false, true} {
				want := tc.events
				if raw {
					want = tc.lines
				}
				got, err := readCodexSSETokens(tc.input, chunk, 1024, raw)
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("input=%q raw=%t chunk=%d got=%q err=%v want=%q", tc.input, raw, chunk, got, err, want)
				}
			}
		}
	}
}

func TestCodexSSEScannerGrowthAndLimits(t *testing.T) {
	const limit = 64 << 10
	for _, raw := range []bool{false, true} {
		for _, eol := range []string{"\n", "\r\n"} {
			exact := strings.Repeat("x", limit-len(eol)) + eol
			got, err := readCodexSSETokens(": prefix\n"+exact, 127, limit, raw)
			want := exact
			if !raw {
				want = strings.TrimSuffix(exact, eol)
			}
			if err != nil || len(got) != 2 || got[1] != want {
				t.Fatalf("exact limit raw=%t eol=%q tokens=%d err=%v", raw, eol, len(got), err)
			}
			got, err = readCodexSSETokens("x"+exact, 127, limit, raw)
			if !errors.Is(err, bufio.ErrTooLong) || len(got) != 0 {
				t.Fatalf("over limit raw=%t err=%v", raw, err)
			}
		}
	}
	// Each physical line fits. The pending event, including comments,
	// must stay within the same limit until JSON can be emitted.
	text := strings.Repeat("x", limit/2)
	input := "data: {\"key\":\r\n: " + text + "\r\ndata: \"" + text + "\"}\r\n\n"
	if got, err := readCodexSSETokens(input, 53, limit, false); !errors.Is(err, bufio.ErrTooLong) || len(got) != 0 {
		t.Fatalf("oversized pending JSON: %d tokens, %v", len(got), err)
	}
	got, err := readCodexSSETokens(input, 53, len(input), false)
	if err != nil || !slices.Equal(got, []string{`data: {"key":"` + text + `"}`, ""}) {
		t.Fatalf("lost JSON across growth: %d tokens, %v", len(got), err)
	}
}

func TestCodexSSESplittersAreIndependent(t *testing.T) {
	a, b := NewCodexSSESplitter(false), NewCodexSSESplitter(false)
	prefix := []byte("data: {\r\n: keep\r\ndata: \"x\":")
	if n, token, err := a(prefix, false); n != 0 || token != nil || err != nil {
		t.Fatal("consumed unfinished event")
	}
	if n, token, err := b([]byte("data: false\r\n"), false); n != 13 || string(token) != "data: false" || err != nil {
		t.Fatalf("second scanner: %d, %q, %v", n, token, err)
	}
	body := append(bytes.Clone(prefix), "true}\r\n"...)
	clear(prefix)
	if n, token, err := a(body, false); n != len(body) || string(token) != `data: {"x":true}` || err != nil {
		t.Fatalf("continued event: %d, %q, %v", n, token, err)
	}
	if n, token, err := a([]byte("\n"), false); n != 1 || token == nil || len(token) != 0 || err != nil {
		t.Fatal("empty event lost after reset")
	}
}

func BenchmarkCodexSSEScanner(b *testing.B) {
	for _, tc := range []struct {
		name, body string
		chunk      int
	}{
		{"small", "event: x\r\ndata: {\"type\":\"response.completed\"}\r\n\r\ndata: [DONE]\n\n", 4096},
		{"large", "data: {\"v\":\"" + strings.Repeat("a", (1<<20)-64) + "\"}\r\n\r\n", 1024},
		{"multiline", "data: {\"v\":\r\n: comment\r\nid: 5\ndata: \"" + strings.Repeat("a", (1<<20)-128) + "\"}\r\n\r\n", 1024},
	} {
		for _, raw := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/raw=%t", tc.name, raw), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(tc.body)))
				for b.Loop() {
					scanner := bufio.NewScanner(codexSSEChunks{strings.NewReader(tc.body), tc.chunk})
					scanner.Buffer(nil, 50<<20)
					scanner.Split(NewCodexSSESplitter(raw))
					for scanner.Scan() {
					}
					if err := scanner.Err(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
