// Package gemini provides in-provider request normalization for Gemini API.
// It ensures incoming v1beta requests meet minimal schema requirements
// expected by Google's Generative Language API.
package gemini

import (
	"fmt"
	"strings"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/gemini/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// ConvertGeminiRequestToGemini normalizes Gemini v1beta requests.
//   - Adds a default role for each content if missing or invalid.
//     The first message defaults to "user", then alternates user/model when needed.
//
// It keeps the payload otherwise unchanged.
func ConvertGeminiRequestToGemini(_ string, inputRawJSON []byte, _ bool) []byte {
	rawJSON := inputRawJSON
	// Fast path: if no contents field, only attach safety settings
	contents := gjson.GetBytes(rawJSON, "contents")
	if !contents.Exists() {
		return common.AttachDefaultSafetySettings(rawJSON, "safetySettings")
	}

	rawJSON = common.NormalizeDeclarations(rawJSON, "tools")

	// Walk contents and fix roles
	out := rawJSON
	prevRole := ""
	idx := 0
	contents.ForEach(func(_ gjson.Result, value gjson.Result) bool {
		role := value.Get("role").String()

		// Only user/model are valid for Gemini v1beta requests
		valid := role == "user" || role == "model"
		if role == "" || !valid {
			var newRole string
			if prevRole == "" {
				newRole = "user"
			} else if prevRole == "user" {
				newRole = "model"
			} else {
				newRole = "user"
			}
			path := fmt.Sprintf("contents.%d.role", idx)
			out, _ = sjson.SetBytes(out, path, newRole)
			role = newRole
		}

		prevRole = role
		idx++
		return true
	})

	// Preserve the original part, including its opaque provider metadata.
	// Generating a synthetic value here corrupts valid Gemini/Vertex history.
	if schema := gjson.GetBytes(out, "generationConfig.responseSchema"); schema.IsObject() {
		if !gjson.GetBytes(out, "generationConfig.responseJsonSchema").Exists() {
			out, _ = sjson.SetRawBytes(out, "generationConfig.responseJsonSchema", []byte(translatorcommon.NormalizeGeminiSchemaTypes(schema)))
		}
		out, _ = sjson.DeleteBytes(out, "generationConfig.responseSchema")
	}

	// Backfill empty functionResponse.name from the preceding functionCall.name.
	// Some clients send function responses with empty names; the Gemini API rejects these.
	out = backfillEmptyFunctionResponseNames(out)

	out = common.AttachDefaultSafetySettings(out, "safetySettings")
	return out
}

// backfillEmptyFunctionResponseNames walks the contents array and for each
// model turn containing functionCall parts, records the call names in order.
// For the immediately following user/function turn containing functionResponse
// parts, any empty name is replaced with the corresponding call name.
func backfillEmptyFunctionResponseNames(data []byte) []byte {
	contents := gjson.GetBytes(data, "contents")
	if !contents.Exists() {
		return data
	}

	out := data
	var pendingCallNames []string
	var namesByID map[string]string

	contents.ForEach(func(contentIdx, content gjson.Result) bool {
		role := content.Get("role").String()

		// Collect functionCall names from model turns
		if role == "model" {
			namesByID = nil
			var names []string
			content.Get("parts").ForEach(func(_, part gjson.Result) bool {
				call := part.Get("functionCall")
				if !call.IsObject() {
					call = part.Get("function_call")
				}
				if call.IsObject() {
					name := call.Get("name").Str
					names = append(names, name)
					if id := call.Get("id").Str; id != "" {
						if namesByID == nil {
							namesByID = make(map[string]string)
						}
						if _, duplicate := namesByID[id]; duplicate {
							name = ""
						}
						namesByID[id] = name
					}
				}
				return true
			})
			if len(names) > 0 {
				pendingCallNames = names
			} else {
				pendingCallNames = nil
			}
			return true
		}

		// Backfill empty functionResponse names from pending call names
		if len(pendingCallNames) > 0 {
			ri := 0
			content.Get("parts").ForEach(func(partIdx, part gjson.Result) bool {
				key := "functionResponse"
				response := part.Get(key)
				if !response.IsObject() {
					key = "function_response"
					response = part.Get(key)
				}
				if response.IsObject() {
					var name string
					if id := response.Get("id").Str; id != "" && namesByID != nil {
						name = namesByID[id]
					} else if ri < len(pendingCallNames) {
						name = pendingCallNames[ri]
					}
					if name != "" && strings.TrimSpace(response.Get("name").Str) == "" {
						out, _ = sjson.SetBytes(out, fmt.Sprintf("contents.%d.parts.%d.%s.name", contentIdx.Int(), partIdx.Int(), key), name)
					}
					ri++
				}
				return true
			})
			pendingCallNames = nil
		}

		return true
	})

	return out
}
