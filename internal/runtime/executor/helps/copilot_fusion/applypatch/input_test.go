package applypatch

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestInputDecoderMatchesWholeAndFragmentedArguments(t *testing.T) {
	for _, pair := range []struct{ wire, want string }{
		{WrapInput(""), ""},
		{WrapInput(" a\n中\t文 \"quoted\" — 🍀\r\n\x00"), " a\n中\t文 \"quoted\" — 🍀\r\n\x00"},
		{` {"\u0069\u006e\u0070\u0075\u0074" : "\ud83c\udf40\t\u6587"} `, "🍀\t文"},
		{`{"input":"\\\/\"\b\f\n\r\t"}`, "\\/\"\b\f\n\r\t"},
	} {
		for split := 0; split <= len(pair.wire); split++ {
			var d InputDecoder
			first, err := d.Push(pair.wire[:split])
			if err != nil || d.Complete() != json.Valid([]byte(pair.wire[:split])) {
				t.Fatalf("bad prefix at %d: %v", split, err)
			}
			rest, err := d.Push(pair.wire[split:])
			if err != nil || !d.Complete() || first+rest != pair.want || d.Input() != pair.want {
				t.Fatalf("bad input at split %d: %q, %q, %v", split, first, rest, err)
			}
		}
	}
}

func TestInputDecoderRejectsConflictingOrMalformedEnvelopes(t *testing.T) {
	for _, input := range []string{
		`null`, `[]`, `{}`, `{"INPUT":"x"}`, `{"input":null}`, `{"input":"x","input":"x"}`,
		`{"input":"x","extra":true}`, `{"input":"x"}{}`, `{"input":"\q"}`, `{"input":"\ud800"}`,
		`{"input":"\uDE01"}`, `{"input":"\uD833\u0000"}`, "{\"input\":\"a\n\"}", "{\"input\":\"\x80\"}",
	} {
		var d InputDecoder
		_, err := d.Push(input)
		if err == nil || d.Complete() {
			t.Errorf("accepted invalid envelope %q", input)
			continue
		}
		if _, again := d.Push(WrapInput("ok")); again != err {
			t.Error("lost the original parse error")
		}
	}
}

func TestInputDecoderBoundsInvalidKeys(t *testing.T) {
	var d InputDecoder
	if _, err := d.Push(`{"` + strings.Repeat("x", 1<<20)); err == nil || len(d.keyRaw) > 32 {
		t.Fatal("retained an oversized key")
	}
}

func FuzzInputDecoderRoundTrip(f *testing.F) {
	f.Add("sample 🍀\n\x00", uint16(8))
	f.Add("\\tail", uint16(0))
	f.Fuzz(func(t *testing.T, value string, at uint16) {
		raw := WrapInput(value)
		var expected struct{ Input string }
		if err := json.Unmarshal([]byte(raw), &expected); err != nil {
			t.Fatal(err)
		}
		split := int(at) % (len(raw) + 1)
		var d InputDecoder
		a, err := d.Push(raw[:split])
		if err != nil {
			t.Fatal(err)
		}
		b, err := d.Push(raw[split:])
		if err != nil || !d.Complete() || a+b != expected.Input {
			t.Fatal("fragmented decoding disagrees with the JSON envelope")
		}
	})
}
