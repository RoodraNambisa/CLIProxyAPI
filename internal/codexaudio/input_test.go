package codexaudio

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func packet(rate, channels byte, crc bool, data []byte) []byte {
	header := []byte{255, 0xf1, 0x40 | rate<<2 | channels>>2, channels << 6, 0, 0, 0xfc}
	if crc {
		header[1] = 0xf0
		header = append(header, 0, 0)
	}
	size := len(header) + len(data)
	header[3] |= byte(size >> 11)
	header[4] = byte(size >> 3)
	header[5] = byte(size<<5) | 31
	return append(header, data...)
}

func clip(data []byte) string {
	return `{"type":"input_audio","audio_url":"data:audio/mp4;base64,` + base64.StdEncoding.EncodeToString(data) + `"}`
}

func message(parts ...string) []byte {
	return []byte(`{"input":[{"role":"user","content":[` + strings.Join(parts, ",") + `]}]}`)
}

func extract(t *testing.T, body []byte, path string) []byte {
	t.Helper()
	url := gjson.GetBytes(body, path+".audio_url").Str
	data, ok := strings.CutPrefix(url, "data:audio/mp4;base64,")
	if !ok {
		t.Fatal("missing MP4 data URL")
	}
	out, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func findBox(t *testing.T, data []byte, names ...string) []byte {
	t.Helper()
	for _, name := range names {
		for len(data) >= 8 {
			n := int(binary.BigEndian.Uint32(data))
			if n < 8 || n > len(data) {
				t.Fatal("invalid box size")
			}
			if string(data[4:8]) == name {
				data = data[8:n]
				name = ""
				break
			}
			data = data[n:]
		}
		if name != "" {
			t.Fatalf("missing box %s", name)
		}
	}
	return data
}

func TestLosslessM4A(t *testing.T) {
	for _, tc := range []struct {
		index, channels byte
		rate            uint32
	}{{3, 2, 48000}, {4, 1, 44100}, {8, 1, 16000}, {2, 2, 64000}} {
		first, second := []byte{1, 2, 0xff, 0xf1}, bytes.Repeat([]byte{7}, 4096)
		data := append(packet(tc.index, tc.channels, false, first), packet(tc.index, tc.channels, true, second)...)
		req := message(clip(data))
		original := bytes.Clone(req)
		body, err := Normalize(t.Context(), req)
		if err != nil || !json.Valid(body) || !bytes.Equal(req, original) {
			t.Fatalf("conversion: %v", err)
		}
		m := extract(t, body, "input.0.content.0")
		if string(findBox(t, m, "ftyp")[:4]) != "M4A " || !bytes.Equal(findBox(t, m, "mdat"), append(first, second...)) {
			t.Fatal("payload changed")
		}
		media := findBox(t, m, "moov", "trak", "mdia")
		head := findBox(t, media, "mdhd")
		u32 := binary.BigEndian.Uint32
		if u32(head[12:]) != tc.rate || u32(head[16:]) != 2048 {
			t.Fatal("duration or frequency changed")
		}
		table := findBox(t, media, "minf", "stbl")
		desc := findBox(t, table, "stsd")
		audio := findBox(t, desc[8:], "mp4a")
		if u32(audio[16:])>>16 != uint32(tc.channels) || u32(audio[24:])>>16 != tc.rate {
			t.Fatal("wrong audio track format")
		}
		asc := uint16(2<<11) | uint16(tc.index)<<7 | uint16(tc.channels)<<3
		if !bytes.Contains(findBox(t, audio[28:], "esds"), []byte{5, 2, byte(asc >> 8), byte(asc)}) {
			t.Fatal("wrong AAC configuration")
		}
		sizes := findBox(t, table, "stsz")
		if u32(sizes[8:]) != 2 || u32(sizes[12:]) != 4 || u32(sizes[16:]) != 4096 {
			t.Fatal("wrong sample sizes")
		}
		stco := findBox(t, table, "stco")
		if u32(stco[8:]) != uint32(bytes.Index(m, first)) {
			t.Fatal("wrong sample offset")
		}
		secondPass, err := Normalize(t.Context(), body)
		if err != nil || &secondPass[0] != &body[0] {
			t.Fatal("remuxed a valid M4A during replay")
		}
	}
}

func TestScopedInlineEdits(t *testing.T) {
	a := clip(packet(3, 2, false, []byte{11}))
	b := strings.ReplaceAll(strings.Replace(clip(packet(4, 1, false, []byte{22})), "audio/mp4", "audio/aac", 1), "/", `\/`)
	b = strings.Replace(b, "audio_url", `audio_\u0075rl`, 1)
	untouched := `{"type":"function_call_output","output":[` + a + `]}`
	body := []byte(`{ "n":9007199254740993,"input":[` + untouched + `, {"type":"message","role":"user","content":[` + a + `,{"type":"input_text","text":"hi"},` + b + `]}],"metadata":` + a + ` }`)
	out, err := Normalize(t.Context(), body)
	if err != nil || !json.Valid(out) || !bytes.Contains(out, []byte(untouched)) || !bytes.HasSuffix(out, []byte(a+` }`)) || !bytes.HasPrefix(out, []byte(`{ "n":9007199254740993,`)) {
		t.Fatalf("bad scoped edit: %v", err)
	}
	for path, want := range map[string]byte{"input.1.content.0": 11, "input.1.content.2": 22} {
		if !bytes.Equal(findBox(t, extract(t, out, path), "mdat"), []byte{want}) {
			t.Fatal("swapped recordings")
		}
	}
}

func TestLeaveOtherInputsUntouched(t *testing.T) {
	for _, body := range [][]byte{
		[]byte(`{"input":"mention audio_url and input_audio"}`),
		message(clip([]byte("\x00\x00\x00\x1cftypM4A "))),
		message(clip([]byte("\xff\xfb\x90\x64mp3"))),
		message(`{"type":"input_audio","audio_url":"https://example.com/test.m4a"}`),
		message(`{"type":"input_audio","audio_url":"data:audio/wav;base64,UklGRg=="}`),
		bytes.Replace(message(clip(packet(3, 1, false, []byte{1}))), []byte("user"), []byte("assistant"), 1),
		[]byte(`{"previous_response_id":"prev","input":[{"role":"user","content":"next"}]}`),
	} {
		got, err := Normalize(t.Context(), body)
		if err != nil || &body[0] != &got[0] {
			t.Fatalf("changed unrelated input: %v", err)
		}
	}
}

func TestRejectBrokenAudioAtomically(t *testing.T) {
	good := packet(3, 2, false, []byte{1, 2})
	for _, bad := range [][]byte{
		good[:6], good[:len(good)-1], packet(3, 2, true, nil), append(bytes.Clone(good), 0),
		packet(15, 1, false, []byte{1}), packet(0, 1, false, []byte{1}), packet(3, 0, false, []byte{1}),
		append(bytes.Clone(good), packet(4, 2, false, []byte{3})...),
		append(bytes.Clone(good), packet(3, 1, false, []byte{3})...),
		append(bytes.Clone(good[:6]), 0xff, 1, 2),
	} {
		input := message(clip(good), clip(bad))
		orig := bytes.Clone(input)
		if got, err := Normalize(t.Context(), input); err == nil || got != nil || !bytes.Equal(input, orig) {
			t.Errorf("accepted damaged stream: %x", bad)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Normalize(ctx, message(clip(good))); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	budget := len(good) - 1
	if _, err := decodeTrack(t.Context(), base64.StdEncoding.EncodeToString(good), &budget); !errors.Is(err, errLimit) {
		t.Fatal(err)
	}
}

func FuzzInlineAAC(f *testing.F) {
	f.Add(packet(3, 2, false, []byte{1, 2, 3}))
	f.Add([]byte{255, 241, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			t.Skip()
		}
		req := message(clip(data))
		got, err := Normalize(t.Context(), req)
		if err != nil {
			return
		}
		if !json.Valid(got) {
			t.Fatal("invalid JSON")
		}
		again, err := Normalize(t.Context(), got)
		if err != nil || !bytes.Equal(again, got) {
			t.Fatal("not idempotent")
		}
	})
}

func BenchmarkNormalize(b *testing.B) {
	for name, input := range map[string][]byte{
		"no-audio":  []byte(`{"input":[{"role":"user","content":"question"}]}`),
		"long-text": message(`{"type":"input_text","text":"` + strings.Repeat("a", 10<<20) + `"}`),
		"long-aac":  message(clip(bytes.Repeat(packet(3, 2, false, bytes.Repeat([]byte{1}, 680)), 41049))),
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(input)))
			for b.Loop() {
				if _, err := Normalize(b.Context(), input); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
