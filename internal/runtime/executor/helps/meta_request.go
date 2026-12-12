package helps

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/signature"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// RestoreMetaAudio keeps the nested inline audio part accepted by Muse when
// the shared Codex translator has only emitted the surrounding text.
func RestoreMetaAudio(wire, src []byte) []byte {
	if !bytes.Contains(src, []byte("input_audio")) {
		return wire
	}
	items := gjson.GetBytes(wire, "input").Array()
	next := 0
	for _, msg := range gjson.GetBytes(src, "messages").Array() {
		if msg.Get("role").String() != "user" {
			continue
		}
		for next < len(items) && items[next].Get("role").String() != "user" {
			next++
		}
		if next >= len(items) {
			break
		}
		current := items[next].Get("content")
		if !current.Get(`#(type=="input_audio")`).Exists() {
			for _, part := range msg.Get("content").Array() {
				if part.Get("type").String() == "input_audio" {
					wire, _ = sjson.SetRawBytes(wire, fmt.Sprintf("input.%d.content.-1", next), []byte(part.Raw))
				}
			}
		}
		next++
	}
	return wire
}

func NormalizeMetaRequest(wire, src []byte, model string) []byte {
	wire, _ = sjson.SetBytes(wire, "model", model)
	wire, _ = sjson.SetBytes(wire, "stream", true)
	for _, key := range []string{"generate", "safety_identifier", "stream_options", "client_metadata"} {
		if gjson.GetBytes(wire, key).Exists() {
			wire, _ = sjson.DeleteBytes(wire, key)
		}
	}
	retention := gjson.GetBytes(src, "prompt_cache_retention")
	if retention.Type == gjson.String && strings.TrimSpace(retention.String()) != "" {
		wire, _ = sjson.SetBytes(wire, "prompt_cache_retention", strings.TrimSpace(retention.String()))
	} else {
		wire, _ = sjson.DeleteBytes(wire, "prompt_cache_retention")
	}
	includes := gjson.GetBytes(wire, "include").Array()
	for i := len(includes) - 1; i >= 0; i-- {
		switch includes[i].String() {
		case "output.encrypted_content", "web_search_call.results":
			wire, _ = sjson.DeleteBytes(wire, fmt.Sprintf("include.%d", i))
		}
	}
	for i, item := range gjson.GetBytes(wire, "input").Array() {
		if item.Get("type").String() != "reasoning" {
			continue
		}
		prefix := fmt.Sprintf("input.%d.", i)
		ec := item.Get("encrypted_content").String()
		switch signature.DetectSignatureProvider(ec) {
		case signature.SignatureProviderClaude, signature.SignatureProviderGPT, signature.SignatureProviderGemini:
			wire, _ = sjson.DeleteBytes(wire, prefix+"encrypted_content")
			if !gjson.GetBytes(wire, "store").Bool() {
				wire, _ = sjson.DeleteBytes(wire, prefix+"id")
			}
		}
		if content := item.Get("content"); content.IsArray() {
			if len(item.Get("summary").Array()) == 0 {
				var summary []map[string]string
				for _, part := range content.Array() {
					if text := part.Get("text").String(); text != "" {
						summary = append(summary, map[string]string{"type": "summary_text", "text": text})
					}
				}
				if len(summary) > 0 {
					raw, _ := json.Marshal(summary)
					wire, _ = sjson.SetRawBytes(wire, prefix+"summary", raw)
				}
			}
			wire, _ = sjson.SetRawBytes(wire, prefix+"content", []byte("[]"))
		}
	}
	return wire
}
