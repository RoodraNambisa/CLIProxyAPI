package codexaudio

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/tidwall/gjson"
)

func TestResponsesAudioFormatsAndToolResults(t *testing.T) {
	aac := packet(4, 1, false, []byte{3, 1, 4})
	raw := `{"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"before"},{"type":"input_audio","input_audio":{"data":"AQID","format":"mp3"},"prompt_cache_breakpoint":true},{"type":"input_audio","data":"AAECAw==","format":"pcm16","sample_rate":24000}]},{"type":"function_call_output","call_id":"c","output":[{"type":"input_audio","input_audio":{"mime_type":"audio/aac","data":"` + base64.StdEncoding.EncodeToString(aac) + `"}},{"type":"input_audio","audio_url":"data:audio/wav;base64,AAEC","input_audio":{"data":"omit"}}]},{"type":"custom_tool_call_output","output":[{"type":"input_audio","data":"data:audio/ogg;base64,AQID"}]}],"id":9007199254740993}`
	data := []byte(raw)
	if !HasAudio(data) {
		t.Fatal("audio missing")
	}
	out, err := NormalizeResponses(t.Context(), data)
	if err != nil || !json.Valid(out) || string(data) != raw {
		t.Fatalf("conversion: %v", err)
	}
	obj := gjson.ParseBytes(out)
	for path, want := range map[string]string{
		"input.0.content.0.text": "before", "input.0.content.1.audio_url": "data:audio/mpeg;base64,AQID", "input.0.content.1.prompt_cache_breakpoint": "true",
		"input.0.content.2.audio_url": "data:audio/pcm;base64,AAECAw==", "input.0.content.2.format.type": "audio/pcm", "input.0.content.2.format.sample_rate": "24000",
		"input.1.output.1.audio_url": "data:audio/wav;base64,AAEC", "input.2.output.0.audio_url": "data:audio/ogg;base64,AQID", "id": "9007199254740993",
	} {
		if got := obj.Get(path).String(); got != want {
			t.Fatalf("%s = %s", path, got)
		}
	}
	if bytes.Contains(out, []byte("omit")) || bytes.Contains(out, []byte(`"input_audio":`)) {
		t.Error("duplicate audio copy")
	}
	if !bytes.Contains(extract(t, out, "input.1.output.0"), []byte("mdat\x03\x01\x04")) {
		t.Error("lost bytes")
	}
	retry, err := NormalizeResponses(t.Context(), out)
	if err != nil || &retry[0] != &out[0] {
		t.Fatalf("unnecessary rewrite on retry: %v", err)
	}
	custom, err := Normalize(t.Context(), data)
	if err != nil || &custom[0] != &data[0] {
		t.Error("changed custom request")
	}
}
func TestResponsesAudioValidation(t *testing.T) {
	for _, part := range []string{
		`"audio_url":"https://example.invalid/audio"`, `"data":"AA\"B"`, `"data":"AAAA","format":"bad"`,
		`"data":"AQID","format":"pcm16","sample_rate":8000`, `"data":"AAE=","format":"pcm16"`,
		`"audio_url":"data:audio/pcm;base64,AAE=","format":{"type":"audio/pcm","sample_rate":7999}`,
		`"data":"AAE=","format":"pcm16","sample_rate":48001`,
		`"input_audio":{"data":"!!!!","format":"wav"}`, `"data":"=A"`, `"audio_url":"data:audio/mp4;base64,"`,
	} {
		src := message(`{"type":"input_audio",` + part + `}`)
		if got, err := NormalizeResponses(t.Context(), src); err == nil || got != nil {
			t.Errorf("accepted %s", part)
		}
	}
	if HasAudio(message(`{"type":"input_text","text":"input_audio"}`)) {
		t.Error("mistook text for audio")
	}
	if _, err := parseRecording(gjson.Result{Raw: `{"data":"` + strings.Repeat("A", maxDataURL+1) + `"}`, Type: gjson.JSON}); !errors.Is(err, errURLSize) {
		t.Error("URL limit", err)
	}
}

func TestResponsesAudioDuration(t *testing.T) {
	wave := make([]byte, 44+1201)
	copy(wave, "RIFF")
	copy(wave[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(wave[16:], 16)
	binary.LittleEndian.PutUint16(wave[20:], 1)
	binary.LittleEndian.PutUint32(wave[28:], 1)
	copy(wave[36:], "data")
	binary.LittleEndian.PutUint32(wave[40:], 1201)
	for _, tc := range []struct {
		mime  string
		bytes []byte
	}{
		{"wav", wave},
		{"aac", bytes.Repeat(packet(11, 1, false, []byte{1}), 9376)},
	} {
		body := message(`{"type":"input_audio","data":"` + base64.StdEncoding.EncodeToString(tc.bytes) + `","format":"` + tc.mime + `"}`)
		if _, err := NormalizeResponses(t.Context(), body); !errors.Is(err, errDuration) {
			t.Errorf("%s over limit: %v", tc.mime, err)
		}
	}
	binary.LittleEndian.PutUint32(wave[40:], 1200)
	if tooLong(binaryClip(wave)) {
		t.Error("inclusive duration")
	}
	duration := func(n uint32) []byte {
		var out movieBytes
		out = append(out, fileType...)
		outer := out.begin("moov")
		inner := out.begin("mvhd")
		out.words(0, 0, 0, 48000, n)
		out.end(inner)
		out.end(outer)
		return out
	}
	for _, n := range []uint32{48000 * 1200, 48000*1200 + 1} {
		src := duration(n)
		if tooLong(encodedClip{base64.StdEncoding.EncodeToString(src), len(src)}) != (n > 48000*1200) {
			t.Fatal("wrong MP4 duration", n)
		}
	}
}
func BenchmarkResponsesAudio(b *testing.B) {
	for name, src := range map[string][]byte{
		"no-audio": message(`{"type":"input_text","text":"` + strings.Repeat("a", 10<<20) + `"}`),
		"long-aac": message(clip(bytes.Repeat(packet(3, 2, false, bytes.Repeat([]byte{1}, 680)), 41049))),
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(src)))
			for b.Loop() {
				if _, err := NormalizeResponses(b.Context(), src); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
