package helps

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// AntigravityBufferedResponse folds a streamed upstream into one JSON answer.
// Only the live text run, structured parts and latest envelope are retained.
// The scanner may reuse its line immediately after Append returns.
type AntigravityBufferedResponse struct {
	responseTemplate, traceID, finishReason, modelVersion, responseID, role, usageRaw string
	parts                                                                             []any
	pendingKind                                                                       string
	pendingText                                                                       strings.Builder
	pendingThoughtSig                                                                 string
}

func (a *AntigravityBufferedResponse) flushPending() {
	if a.pendingKind == "" {
		return
	}
	text := a.pendingText.String()
	if strings.TrimSpace(text) != "" || a.pendingThoughtSig != "" {
		part := map[string]any{"text": text}
		if a.pendingKind == "thought" {
			part["thought"] = true
		}
		if a.pendingThoughtSig != "" {
			part["thoughtSignature"] = a.pendingThoughtSig
		}
		a.parts = append(a.parts, part)
	}
	a.pendingKind = ""
	a.pendingText.Reset()
	a.pendingThoughtSig = ""
}

// Keep nested JSON opaque. Decoding function arguments into interface{}
// rounds integer identifiers above 2^53.
func antigravityStructuredPart(part gjson.Result) map[string]json.RawMessage {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(part.Raw), &fields); err != nil || fields == nil {
		return map[string]json.RawMessage{}
	}
	if sig := fields["thought_signature"]; len(sig) > 0 && part.Get("thought_signature").String() != "" {
		if part.Get("thoughtSignature").String() == "" {
			fields["thoughtSignature"] = sig
		}
		delete(fields, "thought_signature")
	}
	if data, exists := fields["inline_data"]; exists {
		fields["inlineData"] = data
		delete(fields, "inline_data")
	}
	return fields
}

// Append consumes a single data payload, without the SSE field prefix.
func (a *AntigravityBufferedResponse) Append(line []byte) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 || !gjson.ValidBytes(trimmed) {
		return
	}

	root := gjson.ParseBytes(trimmed)
	responseNode := root.Get("response")
	if !responseNode.Exists() {
		if root.Get("candidates").Exists() {
			responseNode = root
		} else {
			return
		}
	}
	a.responseTemplate = responseNode.Raw

	if traceResult := root.Get("traceId"); traceResult.Exists() && traceResult.String() != "" {
		a.traceID = traceResult.String()
	}

	if roleResult := responseNode.Get("candidates.0.content.role"); roleResult.Exists() {
		a.role = roleResult.String()
	}

	if finishResult := responseNode.Get("candidates.0.finishReason"); finishResult.Exists() && finishResult.String() != "" {
		a.finishReason = finishResult.String()
	}

	if modelResult := responseNode.Get("modelVersion"); modelResult.Exists() && modelResult.String() != "" {
		a.modelVersion = modelResult.String()
	}
	if responseIDResult := responseNode.Get("responseId"); responseIDResult.Exists() && responseIDResult.String() != "" {
		a.responseID = responseIDResult.String()
	}
	if usageResult := responseNode.Get("usageMetadata"); usageResult.Exists() {
		a.usageRaw = usageResult.Raw
	} else if usageMetadataResult := root.Get("usageMetadata"); usageMetadataResult.Exists() {
		a.usageRaw = usageMetadataResult.Raw
	}

	if partsResult := responseNode.Get("candidates.0.content.parts"); partsResult.IsArray() {
		for _, part := range partsResult.Array() {
			hasFunctionCall := part.Get("functionCall").Exists()
			hasInlineData := part.Get("inlineData").Exists() || part.Get("inline_data").Exists()
			sig := part.Get("thoughtSignature").String()
			if sig == "" {
				sig = part.Get("thought_signature").String()
			}
			text := part.Get("text").String()
			thought := part.Get("thought").Bool()

			if hasFunctionCall || hasInlineData {
				a.flushPending()
				a.parts = append(a.parts, antigravityStructuredPart(part))
				continue
			}

			if thought || part.Get("text").Exists() {
				kind := "text"
				if thought {
					kind = "thought"
				}
				if a.pendingKind != "" && a.pendingKind != kind {
					a.flushPending()
				}
				a.pendingKind = kind
				a.pendingText.WriteString(text)
				if kind == "thought" && sig != "" {
					a.pendingThoughtSig = sig
				}
				continue
			}

			a.flushPending()
			a.parts = append(a.parts, antigravityStructuredPart(part))
		}
	}

}

// Response finishes the accumulated answer. Attach the (potentially large)
// contents last so each metadata update avoids copying completed output.
func (a *AntigravityBufferedResponse) Response() []byte {
	a.flushPending()
	if a.parts == nil {
		a.parts = []any{}
	}
	template := a.responseTemplate
	if template == "" {
		template = `{"candidates":[{"content":{"role":"model","parts":[]}}]}`
	}
	if a.role != "" {
		template, _ = sjson.Set(template, "candidates.0.content.role", a.role)
	}
	if a.finishReason != "" {
		template, _ = sjson.Set(template, "candidates.0.finishReason", a.finishReason)
	}
	if a.modelVersion != "" {
		template, _ = sjson.Set(template, "modelVersion", a.modelVersion)
	}
	if a.responseID != "" {
		template, _ = sjson.Set(template, "responseId", a.responseID)
	}
	if a.usageRaw != "" {
		template, _ = sjson.SetRaw(template, "usageMetadata", a.usageRaw)
	} else if !gjson.Get(template, "usageMetadata").Exists() {
		template, _ = sjson.SetRaw(template, "usageMetadata", `{"promptTokenCount":0,"candidatesTokenCount":0,"totalTokenCount":0}`)
	}
	parts, _ := json.Marshal(a.parts)
	response, _ := sjson.SetRawBytes([]byte(template), "candidates.0.content.parts", parts)
	trace, _ := json.Marshal(a.traceID)
	out := make([]byte, 0, len(response)+len(trace)+len(`{"response":,"traceId":}`))
	out = append(out, `{"response":`...)
	out = append(out, response...)
	out = append(out, `,"traceId":`...)
	out = append(out, trace...)
	return append(out, '}')
}
