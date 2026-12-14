package logpreview

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"
)

const canary = "FAKE_PREVIEW_CANARY"

func requireSafe(t *testing.T, data []byte, want ...string) {
	t.Helper()
	if bytes.Contains(data, []byte(canary)) || !utf8.Valid(data) {
		t.Fatalf("unsafe preview: %.300q", data)
	}
	for _, s := range want {
		if !bytes.Contains(data, []byte(s)) {
			t.Fatalf("missing %q in %.300q", s, data)
		}
	}
}

func mustBody(t *testing.T, raw, kind string, want ...string) []byte {
	t.Helper()
	src := []byte(raw)
	got, reason := Body(src, kind, false)
	if reason != "" {
		t.Fatalf("unexpected omission %q for %.100q", reason, raw)
	}
	if string(src) != raw {
		t.Fatal("input changed")
	}
	clear(src)
	requireSafe(t, got, want...)
	if cap(got) != len(got) {
		t.Fatalf("retained %d bytes for %d-byte preview", cap(got), len(got))
	}
	return got
}

func TestJSONPreservesSource(t *testing.T) {
	raw := " \r\n" + `{  "service_tier" : "priority", "messages": [
  { "role":"user", "content":"Hello 你好 \u263a \"quoted\" \nnext" },
  {"role":"assistant","content":"ordinary text", "p\u0061ssword" : "FAKE_PREVIEW_CANARY"}
], "n": -1.2300e-30, "id":90071992547409931234, "max_output_tokens":500, "usage":{"input_tokens":31},"stream":true }` + "\t\n"
	want := strings.ReplaceAll(raw, canary, redacted)
	for _, kind := range []string{"application/json", "Application/Problem+JSON; charset=UTF-8", "", "text/plain", "websocket"} {
		got := mustBody(t, raw, kind)
		if string(got) != want {
			t.Fatalf("%s changed source format\n got %s\nwant %s", kind, got, want)
		}
	}
	for _, s := range []string{`null`, `false`, `42.00`, `"ok"`, `[]`, `[null,10,{"text":"hello"}]`} {
		if got := mustBody(t, s, "application/json"); string(got) != s {
			t.Errorf("changed scalar/array %q", s)
		}
	}
}

func TestJSONNestedCredentials(t *testing.T) {
	raw := `{ "k":[{"authorization":"FAKE_PREVIEW_CANARY","Proxy-Authorization":"FAKE_PREVIEW_CANARY",
		"headers":{"X-Api-Key":"FAKE_PREVIEW_CANARY","Content-Type":"application/json","X-Custom":"FAKE_PREVIEW_CANARY"},
		"Cookie":"id=FAKE_PREVIEW_CANARY; csrf=FAKE_PREVIEW_CANARY",
		"set-cookie":["FAKE_PREVIEW_CANARY"],"accessToken":"FAKE_PREVIEW_CANARY",
		"refresh_token":"FAKE_PREVIEW_CANARY","auth":{"a":["FAKE_PREVIEW_CANARY"]},
		"x-goog-api-key":"FAKE_PREVIEW_CANARY","session_id":"FAKE_PREVIEW_CANARY",
		"client_secret":{"nested":{"keepOut":"FAKE_PREVIEW_CANARY"}},"secretKey":"FAKE_PREVIEW_CANARY",
		"Key":12345,"passWORD":true,"sig":null,"private_key":"FAKE_PREVIEW_CANARY"}],
		"arguments":"{\"secret\":\"FAKE_PREVIEW_CANARY\", \"service_tier\":\"default\"}",
		"txt":"Bearer FAKE_PREVIEW_CANARY",
		"token":["FAKE_PREVIEW_CANARY",{"quoted":"\\\"}]," }],
		"url":"https:\/\/example.test\/a?X-Amz-Signature=FAKE_PREVIEW_CANARY&unused=FAKE_PREVIEW_CANARY",
		"answer":"safe" }`
	got := mustBody(t, raw, "application/json", `"Content-Type":"application/json"`,
		`"Key":"[REDACTED]"`, `"sig":"[REDACTED]"`, `"passWORD":"[REDACTED]"`,
		`\"service_tier\":\"default\"`, `"answer":"safe"`)
	if !json.Valid(got) || bytes.Contains(got, []byte("keepOut")) {
		t.Fatalf("bad result: %s", got)
	}
}

func TestEmbeddedJSONBoundsAndEscapes(t *testing.T) {
	for _, value := range []string{
		`{"t\u006fken":"FAKE_PREVIEW_CANARY"}`,
		`{"secret":"FAKE_PREVIEW_CANARY"`,
		`{"a":1,"a":"FAKE_PREVIEW_CANARY"}`,
		`[{"key":"FAKE_PREVIEW_CANARY"}]`,
		`{\"token\":\"FAKE_PREVIEW_CANARY\"}`,
		strings.Repeat("[", maxDepth+1) + `"FAKE_PREVIEW_CANARY"` + strings.Repeat("]", maxDepth+1),
	} {
		for range maxEmbedded + 2 {
			quoted, _ := json.Marshal(value)
			value = string(quoted)
			got := mustBody(t, `{"arguments":`+value+`,"text":"ok"}`, "application/json", redacted, `"text":"ok"`)
			if !json.Valid(got) {
				t.Fatal("invalid replacement")
			}
		}
	}
}

func TestBodyOmission(t *testing.T) {
	for _, tc := range []struct {
		name, raw, kind string
		truncated       bool
	}{
		{"complete but truncated", `{"text":"FAKE_PREVIEW_CANARY"}`, "application/json", true},
		{"truncated plain", "FAKE_PREVIEW_CANARY", "text/plain", true},
		{"missing close", `{"x":"FAKE_PREVIEW_CANARY"`, "", false},
		{"missing value", `{"x":}`, "application/json", false},
		{"trailing junk", `{}FAKE_PREVIEW_CANARY`, "application/json", false},
		{"duplicate", `{"n":"FAKE_PREVIEW_CANARY","n":1}`, "application/json", false},
		{"escaped duplicate", `{"token":"FAKE_PREVIEW_CANARY","t\u006fken":"other"}`, "", false},
		{"invalid UTF8", "{\"text\":\"\xff\"}", "", false},
		{"binary", "abc\x00FAKE_PREVIEW_CANARY", "", false},
		{"binary content type", "FAKE_PREVIEW_CANARY", "application/octet-stream", false},
		{"audio", `{"text":"FAKE_PREVIEW_CANARY"}`, "audio/mpeg", false},
		{"video", "FAKE_PREVIEW_CANARY", "video/mp4", false},
		{"multipart", "FAKE_PREVIEW_CANARY", "multipart/form-data; boundary=a", false},
		{"unsupported charset", `{"x":"FAKE_PREVIEW_CANARY"}`, "application/json; charset=utf-16", false},
		{"WS audio", `{"delta":"FAKE_PREVIEW_CANARY","type":"response.output_audio.delta"}`, "ws", false},
		{"SSE malformed", "event: response.failed\ndata: {\"x\":\"FAKE_PREVIEW_CANARY\"\n\n", "text/event-stream", false},
		{"SSE unknown", "bad: FAKE_PREVIEW_CANARY\n\n", "text/event-stream", false},
		{"bad form", "a=foo%ZZ", "application/x-www-form-urlencoded", false},
		{"too deep", strings.Repeat("[", maxDepth+1) + "0" + strings.Repeat("]", maxDepth+1), "", false},
		{"hidden too deep", `{"secret":` + strings.Repeat("[", maxDepth) + "0" + strings.Repeat("]", maxDepth) + "}", "", false},
		{"huge key", `{"` + strings.Repeat("k", maxKeyBytes+1) + `":"FAKE_PREVIEW_CANARY"}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clean, reason := Body([]byte(tc.raw), tc.kind, tc.truncated)
			if reason == "" || len(clean) != 0 {
				t.Fatalf("unexpected preview %q (%q)", clean, reason)
			}
		})
	}
}

func TestBodyBounded(t *testing.T) {
	oversize := make([]byte, maxJSONBytes+1)
	if got, reason := Body(oversize, "application/json", false); got != nil || reason != "too_large" {
		t.Fatal("oversize document was not rejected up front")
	}
	huge := strings.Repeat("Z", maxScalarBytes*2)
	got := mustBody(t, `{"img":"data:image/png;base64,`+huge+`","output":"visible","b64_json":"`+huge+`"}`,
		"application/json", "visible", redacted)
	if len(got) > 100 {
		t.Fatal("large encoded string retained")
	}
	dense := []byte("[" + strings.Repeat(`{"token":0},`, maxEdits) + "{\"token\":0}]")
	if got, why := Body(dense, "", false); got != nil || why != "limit" {
		t.Fatal("too many replacements accepted")
	}
}

func TestSSE(t *testing.T) {
	raw := ": ping\r\nevent: response.output_text.delta\r\nid: 32\r\nretry: 100\r\n" +
		"data: { \"type\": \"response.output_text.delta\",\r\ndata:   \"delta\":\"你好\", \"api_key\":\"" + canary + "\" }\r\n\r\n" +
		"data: [DONE]\r\n\r\n"
	if got := mustBody(t, raw, "text/event-stream; charset=utf-8"); string(got) != strings.ReplaceAll(raw, canary, redacted) {
		t.Fatalf("changed event framing: %q", got)
	}
	mustBody(t, "data: {\"secret\":{\ndata: \"a\":\""+canary+"\"},\ndata: \"service_tier\":\"default\"}\n\n", "", "service_tier", redacted)
	mustBody(t, "data: Bearer\ndata: "+canary+"\n\n: "+canary+"\nid: "+canary+"\n\n", "text/event-stream", redacted)
	mustBody(t, "data: {\"text\":\"safe\"}\r\rdata: [DONE]\r\r", "", "safe", "[DONE]")
	mustBody(t, `{"type":"response.failed","error":{"message":"Basic FAKE_PREVIEW_CANARY"}}`, "text/event-stream", "response.failed", redacted)
	mustBody(t, `{"type":"response.output_text.delta","delta":"hello"}`, "ws", "hello")
}

func TestForm(t *testing.T) {
	raw := "service_tier=priority&api%5fkey=" + canary + "&key=" + canary + "&key=" + canary +
		"&input=Hello+world&json=%7B%22token%22%3A%22" + canary + "%22%7D&url=https%3A%2F%2Fa%3Fx%3D" + canary
	mustBody(t, raw, "application/x-www-form-urlencoded", "service_tier=priority", "input=Hello+world", "key="+redacted)
}

func TestText(t *testing.T) {
	for _, s := range []string{
		"Authorization: Basic " + canary, "bad proxy-authorization: custom " + canary,
		"Set-Cookie: name=" + canary + "; sid=" + canary, "Cookie: a=" + canary,
		"Bearer " + canary, "auth=" + canary, "X-API-Key: " + canary,
		"Incorrect API key provided: " + canary, "password = '" + canary + " more'",
		"API_key=" + canary, "client_secret:" + canary, "access_token: " + canary,
		"upstream: {\"token\":\"" + canary + "\"}", "error: {\"p\\u0061ssword\":\"" + canary + "\"}",
		"https://name:" + canary + "@example.test/x", "wss://example.test/v1?foo=" + canary,
		"/path?x=" + canary, "url=https%3A%2F%2Fhost%2Fx%3Ffoo%3D" + canary,
		"err: sk-proj-" + canary, "bad AIza" + canary, "received eyJhbGci.eyJxxx." + canary,
		"bad: -----BEGIN RSA PRIVATE KEY-----\n" + canary + "\n-----END RSA PRIVATE KEY-----",
		"data:image/png;base64," + canary, strings.Repeat("b", 128) + canary,
	} {
		t.Run(s[:min(20, len(s))], func(t *testing.T) {
			requireSafe(t, []byte(Text(s, 2048)), redacted)
			mustBody(t, s, "text/plain", redacted)
		})
	}
	for _, s := range []string{"time limit reached", "service_tier=default", "normal 请求", "response.failed", "max_tokens=8192"} {
		if got := Text(s, 256); got != s {
			t.Errorf("over-redacted %q to %q", s, got)
		}
	}
	if got := Text("a你好世界", 5); got != "a你" {
		t.Errorf("UTF-8 truncation: %q", got)
	}
	if Text("abc", 0) != "" || Text("abc", -1) != "" || Text("bad\x00value", 20) != redacted {
		t.Error("invalid text limit or binary")
	}
}

func TestHeaders(t *testing.T) {
	h := http.Header{
		"content-type": {"application/json"}, "X-Request-ID": {"r1", "r2"},
		"Authorization": {"Bearer " + canary}, "Cookie": {"sid=" + canary}, "proxy-authorization": {canary},
		"Set-Cookie": {"session=" + canary}, "Sec-WebSocket-Protocol": {canary},
		"X-Unknown": {canary}, "X-Signature": {canary}, "user-agent": {"ok\r\n" + canary},
		"X-api-key": {canary}, "accept": {"text/plain"},
	}
	got := Headers(h)
	if got.Get("Content-Type") != "application/json" || got.Get("x-unknown") != "" ||
		strings.Join(got.Values("x-request-id"), ",") != "r1,r2" {
		t.Fatalf("bad selection: %v", got)
	}
	got.Set("Accept", "new")
	if h["accept"][0] != "text/plain" || h.Get("Authorization") != "Bearer "+canary {
		t.Error("header input changed")
	}
	for _, values := range got {
		requireSafe(t, []byte(strings.Join(values, "")))
	}
	for _, n := range []int{2, 700, maxHeaderValue, maxHeaderValue + 1} {
		many := make(http.Header)
		for range 128 {
			many.Add("Accept", strings.Repeat("a ", n/2))
		}
		items, size := 0, 0
		for key, values := range Headers(many) {
			for _, v := range values {
				items++
				size += len(key) + len(v) + 4
				if len(v) > maxHeaderValue {
					t.Error("retained an oversize header")
				}
			}
		}
		if items > 64 || size > 16<<10 || items == 0 {
			t.Errorf("budget broken: %d fields, %d bytes", items, size)
		}
	}
}

func TestLargeValuesStayLocal(t *testing.T) {
	// Exactly 1 MiB of ordinary text, including spaces (not a base64 run).
	value := strings.Repeat("a b ", maxScalarBytes/4)
	raw := "data: {\"service_tier\":\"priority\",\r\ndata: \"text\":\"" + value + "\",\r\ndata: \"result\":\"ok\"}\r\n\r\n"
	got := mustBody(t, raw, "text/event-stream", redacted, "priority", "result", "ok")
	if len(got) > 200 || bytes.Count(got, []byte("data:")) != 3 {
		t.Fatalf("unexpected SSE size or line count: %d", len(got))
	}
}

func TestDocumentLimitIsLocal(t *testing.T) {
	// Two independently verifiable documents fit even when their combined
	// byte count is larger than the individual parser's work limit.
	var data bytes.Buffer
	data.Grow(maxJSONBytes + 1024)
	chunk := bytes.Repeat([]byte("A"), 64<<10)
	addPayload := func(n int) {
		for range n / len(chunk) {
			data.Write(chunk)
		}
	}
	for _, tier := range []string{"priority", "default"} {
		data.WriteString("data: {\"service_tier\":\"" + tier + "\",\"blob\":\"")
		addPayload(maxJSONBytes / 2)
		data.WriteString("\"}\n\n")
	}
	got, reason := Body(data.Bytes(), "text/event-stream", false)
	if reason != "" || len(got) > 256 {
		t.Fatalf("large stream: %d bytes, %q", len(got), reason)
	}
	requireSafe(t, got, "priority", "default", redacted)

	data.Reset()
	data.WriteString("=== REQUEST BODY ===\n{\"service_tier\":\"priority\",\"content\":\"")
	addPayload(maxJSONBytes / 2)
	data.WriteString("\"}\n\n=== RESPONSE ===\nStatus: 200\n\n{\"service_tier\":\"default\",\"content\":\"")
	addPayload(maxJSONBytes / 2)
	data.WriteString("\"}\n")
	got, reason = Legacy(data.Bytes(), false)
	if reason != "" || len(got) > 256 {
		t.Fatalf("large file: %d bytes, %q", len(got), reason)
	}
	requireSafe(t, got, "priority", "default", redacted)

	data.Reset()
	data.WriteString("=== REQUEST BODY ===\n{\"content\":\"")
	addPayload(maxJSONBytes)
	data.WriteString("\"}\n=== RESPONSE ===\nStatus: 200\n\n{\"service_tier\":\"default\"}")
	got, reason = Legacy(data.Bytes(), false)
	if reason != "partial" {
		t.Fatalf("oversize section: %q", reason)
	}
	requireSafe(t, got, "[SKIPPED: too_large]", "default")
}

func TestAdditionalRedactionBoundaries(t *testing.T) {
	for _, raw := range []string{
		`{"value":"sk-FAKE_PREVIEW_CANARY","apiTokens":["FAKE_PREVIEW_CANARY"],"service_tier":"default"}`,
		`{"tokenValue":"FAKE_PREVIEW_CANARY","tokens":["FAKE_PREVIEW_CANARY"],"service_tier":"default"}`,
		`{"upstreamHeaders":{"X-Custom":"FAKE_PREVIEW_CANARY"},"service_tier":"default"}`,
		`{"error":"upstream: {\"headers\":{\"custom\":\"FAKE_PREVIEW_CANARY\"}}","service_tier":"default"}`,
		`{"input":"data:audio/mp3;base64,FAKE_PREVIEW_CANARY","service_tier":"default"}`,
		`{"content":"Bearer:FAKE_PREVIEW_CANARY","service_tier":"default"}`,
		`{"keyId":"FAKE_PREVIEW_CANARY","image_b64":"FAKE_PREVIEW_CANARY","service_tier":"default"}`,
		`{"input":"https://test.example/upload#FAKE_PREVIEW_CANARY","service_tier":"default"}`,
	} {
		got := mustBody(t, raw, "application/json", redacted, `"service_tier":"default"`)
		if !json.Valid(got) {
			t.Fatal("invalid JSON")
		}
	}
	for _, raw := range []string{
		"data: pass\ndata: word=" + canary + "\n\n",
		"data: safe\n\ndata:image/png;base64," + canary + "\n\n",
		"data: {\"token\":\"" + canary + "\",\ndata: \"text\":\"ok\"}\n\n",
	} {
		mustBody(t, raw, "text/event-stream", redacted)
	}
	for _, raw := range []string{
		`{"sk-FAKE_PREVIEW_CANARY":"value"}`,
		`{"password=FAKE_PREVIEW_CANARY":"value"}`,
		`{"type":"audio","data":"FAKE_PREVIEW_CANARY"}`,
		`{"type":"video","bytes":"FAKE_PREVIEW_CANARY"}`,
		"GIF89a" + canary,
	} {
		if got, reason := Body([]byte(raw), "", false); len(got) != 0 || reason == "" {
			t.Fatalf("unsafe preview %q (%q)", got, reason)
		}
	}
	num := `{"n":` + strings.Repeat("1", maxScalarBytes) + `,"service_tier":"priority"}`
	if got := mustBody(t, num, "application/json", "priority", redacted); len(got) > 100 {
		t.Fatal("oversize number retained")
	}
}

func TestNoPartialJSON(t *testing.T) {
	raw := []byte(`{"service_tier":"priority","meta":[{"p\u0061ssword":"FAKE_PREVIEW_CANARY"}],"ok":true}`)
	for i := 1; i < len(raw); i++ {
		for _, cut := range []bool{true, false} {
			got, reason := Body(raw[:i], "application/json", cut)
			if got != nil || reason == "" {
				t.Fatalf("returned prefix at byte %d", i)
			}
		}
	}
}

func FuzzBody(f *testing.F) {
	for _, seed := range []string{
		`{"x":[{},["\"\\",true,5.5e6,null]],"key":{"value":0}}`,
		`{"k":"{\"token\":\"test\"}","t\u006fken":"hidden"}`,
		"event: response.created\r\ndata: {\r\ndata: \"type\":\"response.created\"}\r\n\r\n",
		"=== REQUEST BODY ===\n{\"x\":0}\n",
		"abc=\x00\xff",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 64<<10 {
			t.Skip()
		}
		original := bytes.Clone(raw)
		for _, kind := range []string{"", "application/json", "text/event-stream", "application/x-www-form-urlencoded"} {
			got, reason := Body(raw, kind, false)
			if reason != "" && len(got) != 0 || !utf8.Valid(got) || kind == "application/json" && len(got) > 0 && !json.Valid(got) {
				t.Fatalf("invalid preview %q (%q)", got, reason)
			}
		}
		if v := Text(string(raw), 43); !utf8.ValidString(v) || len(v) > 43 {
			t.Fatal("bad text")
		}
		if got, _ := Legacy(raw, false); !utf8.Valid(got) || !bytes.Equal(raw, original) {
			t.Fatal("invalid legacy preview or changed input")
		}
	})
}

func TestConcurrentPreviewCopies(t *testing.T) {
	raw := []byte(`{"token":"FAKE_PREVIEW_CANARY","service_tier":"default"}`)
	h := http.Header{"content-type": {"application/json"}, "Cookie": {canary}}
	for range 6 {
		t.Run("reader", func(t *testing.T) {
			t.Parallel()
			for range 10 {
				got, why := Body(raw, "application/json", false)
				if why != "" || string(got) != `{"token":"[REDACTED]","service_tier":"default"}` {
					t.Fatalf("bad snapshot %q / %s", got, why)
				}
				clear(got)
				headers := Headers(h)
				if headers.Get("Content-Type") != "application/json" || headers.Get("Cookie") != redacted {
					t.Fatalf("bad headers %v", headers)
				}
				headers["Content-Type"][0] = "changed"
				clean, reason := Legacy([]byte(legacyHTTP), false)
				if reason != "" {
					t.Fatalf("legacy gap %q", reason)
				}
				requireSafe(t, clean, "priority")
				clear(clean)
			}
		})
	}
}

func TestMixedMediaKeepsText(t *testing.T) {
	raw := `{"service_tier":"priority","input":[{"type":"text","text":"hello"},{"blob":"FAKE_PREVIEW_CANARY","password":"FAKE_PREVIEW_CANARY","type":"input_audio"},{"type":"video","data":"FAKE_PREVIEW_CANARY"}],"token":"FAKE_PREVIEW_CANARY"}`
	got := mustBody(t, raw, "application/json", "priority", "hello")
	if string(got) != `{"service_tier":"priority","input":[{"type":"text","text":"hello"},"[REDACTED]","[REDACTED]"],"token":"[REDACTED]"}` {
		t.Fatalf("mixed content changed: %s", got)
	}
	for _, src := range []string{`{"\ud800":"FAKE_PREVIEW_CANARY"}`, `{"text":"\uDFFF"}`} {
		if b, reason := Body([]byte(src), "application/json", false); b != nil || reason == "" {
			t.Fatalf("ambiguous Unicode %q (%q)", b, reason)
		}
	}
	mustBody(t, `{"text":"\ud83d\ude00"}`, "application/json", `\ud83d\ude00`)
}
