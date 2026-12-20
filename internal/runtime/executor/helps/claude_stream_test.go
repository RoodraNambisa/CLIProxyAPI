package helps

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

type unexpectedClaudeTail struct{}

func (unexpectedClaudeTail) Read([]byte) (int, error) {
	return 0, errors.New("read past the terminal event")
}

func TestReadClaudeMessageStreamBorrowedFragments(t *testing.T) {
	raw := "data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"" + strings.Repeat("x", 32<<10) + "\"}}\r\n\r\ndata: {\"type\":\"message_stop\"}\r\n"
	got, err := ReadClaudeMessageStream(io.MultiReader(strings.NewReader(raw), unexpectedClaudeTail{}), nil)
	if err != nil || string(got) != raw {
		t.Fatalf("len=%d expected=%d err=%v", len(got), len(raw), err)
	}
	if got, err = ReadClaudeMessageStream(strings.NewReader(strings.TrimSpace(raw)), nil); err != nil || string(got) != strings.TrimSpace(raw) {
		t.Fatalf("final line without EOL: %v", err)
	}
}

func TestClaudeEventReaderPreservesOriginalJSONAndCounts(t *testing.T) {
	raw := []byte(`{"type":"message","stop_reason":"tool_use","content":[{"type":"tool_use","id":"a","name":"call","input":{"value":9007199254740993}}],"usage":{"output_tokens":9007199254740993}}`)
	reader, original, err := ClaudeEventReader(bytes.NewReader(raw), "application/json")
	if err != nil || !bytes.Equal(original, raw) {
		t.Fatalf("raw changed or rejected: %v", err)
	}
	events, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(events, []byte("9007199254740993")) != 3 {
		t.Fatalf("tool or usage lost precision: %s", events)
	}
	if !gjson.GetBytes(raw, "content.0.input.value").Exists() {
		t.Fatal("source mutated")
	}
}
