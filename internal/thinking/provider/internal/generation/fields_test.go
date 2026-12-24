package generation

import (
	"bytes"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/thinking"
)

func TestEditWritesFirstParentAndKeepsOtherFields(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{`{"generationConfig":{},"generationConfig":{"thinkingConfig":{"keep":4,"includeThoughts":false}}}`,
			`{"generationConfig":{"thinkingConfig":{"thinkingBudget":8,"includeThoughts":false}},"generationConfig":{"thinkingConfig":{"keep":4,"includeThoughts":false}}}`},
		{`{"generationConfig":{"thinkingConfig":{},"thinkingConfig":{"include_thoughts":true}}}`,
			`{"generationConfig":{"thinkingConfig":{"thinkingBudget":8,"includeThoughts":true},"thinkingConfig":{"include_thoughts":true}}}`},
		{`{"generationConfig":{"thinkingConfig":{"thinking_level":"high","includeThoughts":null,"include_thoughts":false}}}`,
			`{"generationConfig":{"thinkingConfig":{"thinkingBudget":8,"includeThoughts":false}}}`},
		{`{"generationConfig":[]}`, `{"generationConfig":[]}`},
		{`[]`, `[]`},
	} {
		for _, p := range []Path{Direct, Wrapped} {
			body, want := tc.input, tc.want
			if p == Wrapped {
				body = `{"request":` + body + `}`
				want = `{"request":` + want + `}`
			}
			input := []byte(body)
			got, err := p.Budget(input, 8)
			if err != nil || string(got) != want || string(input) != body {
				t.Errorf("input %s -> %s, err=%v, want %s", body, got, err, want)
			}
		}
	}
}

func TestUnaffectedRequests(t *testing.T) {
	raw := []byte("incomplete")
	if got, ok := Prepare(raw, thinking.ThinkingConfig{}, &registry.ModelInfo{}); ok || !bytes.Equal(got, raw) {
		t.Fatal("unsupported model changed")
	}
	if got, ok := Prepare(raw, thinking.ThinkingConfig{Mode: 99}, nil); ok || !bytes.Equal(got, raw) {
		t.Fatal("unsupported mode changed")
	}
	if got, ok := Prepare(raw, thinking.ThinkingConfig{}, nil); !ok || string(got) != "{}" {
		t.Fatal("missing fallback")
	}
	request := []byte(`{"generationConfig":{"thinkingConfig":{"thinkingBudget":8}}}`)
	got, err := Direct.Budget(request, 8)
	if err != nil || len(got) == 0 || &got[0] != &request[0] {
		t.Fatal("unchanged budget rewrote the request")
	}
}
