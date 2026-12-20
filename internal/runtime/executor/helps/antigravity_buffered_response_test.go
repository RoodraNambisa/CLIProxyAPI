package helps

import (
	"testing"

	"github.com/tidwall/gjson"
)

func TestBufferedResponseOwnsScannerDataAndPreservesToolJSON(t *testing.T) {
	frames := []string{
		`{"traceId":"a","response":{"responseId":"resp","modelVersion":"version","candidates":[{"content":{"role":"model","parts":[{"text":"think","thought":true,"thought_signature":"sig"},{"text":"O"}]}}]}}`,
		`{"response":{"candidates":[{"content":{"parts":[{"text":"K"},{"functionCall":{"name":"f","args":{"id":9007199254740993}}},{"inline_data":{"mimeType":"image/png","data":"AAAA"}}]}}]}}`,
		`{"response":{"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"totalTokenCount":4}}}`,
	}
	var acc AntigravityBufferedResponse
	scratch := make([]byte, 1024)
	for _, frame := range frames {
		n := copy(scratch, frame)
		acc.Append(scratch[:n])
		clear(scratch)
	}
	body := acc.Response()
	if !gjson.ValidBytes(body) {
		t.Fatal("malformed answer")
	}
	root := gjson.ParseBytes(body)
	for key, expected := range map[string]string{
		"traceId": "a", "response.responseId": "resp", "response.modelVersion": "version",
		"response.candidates.0.content.role": "model", "response.candidates.0.finishReason": "STOP",
		"response.candidates.0.content.parts.0.thoughtSignature": "sig",
		"response.candidates.0.content.parts.1.text":             "OK",
		"response.candidates.0.content.parts.3.inlineData.data":  "AAAA",
		"response.usageMetadata.totalTokenCount":                 "4",
	} {
		if v := root.Get(key).String(); v != expected {
			t.Errorf("%s got %q, want %q", key, v, expected)
		}
	}
	if root.Get("response.candidates.0.content.parts.2.functionCall.args.id").Raw != "9007199254740993" {
		t.Error("tool argument lost precision")
	}
}
