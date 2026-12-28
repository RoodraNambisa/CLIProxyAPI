package common

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/signature"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ServerToolPart identifies provider-executed tool parts. They are not
// requests for the caller to execute. Never transfer their metadata to a
// sibling functionCall (including a later part in the same stream).
func ServerToolPart(part gjson.Result) bool {
	found := false
	part.ForEach(func(k, v gjson.Result) bool {
		switch k.Str {
		case "toolCall", "tool_call", "toolResponse", "tool_response", "executableCode", "executable_code", "codeExecutionResult", "code_execution_result":
			found = v.Type != gjson.Null
		}
		return !found
	})
	return found
}

// PartSignature reads only this part. The provider owns the opaque value.
func PartSignature(part gjson.Result) string {
	s := part.Get("thoughtSignature").Str
	if s == "" {
		s = part.Get("thought_signature").Str
	}
	if s == "" || len(s) > signature.MaxGeminiThoughtSignatureLen || signature.IsGeminiThoughtSignatureBypass(s) {
		return ""
	}
	return s
}

// AttachCallMetadata keeps provider-specific data outside user arguments.
func AttachCallMetadata(item []byte, value string) []byte {
	if value != "" {
		item, _ = sjson.SetBytes(item, "extra_content.google.thought_signature", value)
	}
	return item
}

// CallSignature returns the original value for this call only. Do not
// construct signatures from reasoning text, IDs, or a preceding call.
func CallSignature(call gjson.Result) string {
	sig := call.Get("extra_content.google.thought_signature").Str
	if sig == "" || len(sig) > signature.MaxGeminiThoughtSignatureLen || strings.TrimSpace(sig) != sig || signature.IsGeminiThoughtSignatureBypass(sig) || !signature.IsValidGeminiThoughtSignature(sig) {
		return ""
	}
	return sig
}
