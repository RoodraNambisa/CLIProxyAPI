package common

import (
	"strings"

	"github.com/tidwall/gjson"
)

// CustomToolContract keeps the original freeform grammar inside a single
// string field on providers that only accept object arguments.
func CustomToolContract(tool gjson.Result, name string) (string, []byte) {
	description := tool.Get("description").Str
	if name != "apply_patch" {
		return description, []byte(`{"type":"object","properties":{"input":{"type":"string"}},"required":["input"]}`)
	}
	description = strings.TrimSpace(strings.ReplaceAll(description, "This is a FREEFORM tool, so do not wrap the patch in JSON.", ""))
	description = strings.TrimSpace(description + "\n\nPass the complete Codex patch in the input string, starting with *** Begin Patch and ending with *** End Patch. Use *** Add File:, *** Delete File: or *** Update File: and prefix added lines with +.")
	if grammar := tool.Get("format.definition").Str; grammar != "" {
		description += "\n\n" + grammar
	}
	return description, []byte(`{"type":"object","properties":{"input":{"type":"string","description":"Complete patch text"}},"required":["input"],"additionalProperties":false}`)
}

// Only normalized function history uses an envelope. Never unwrap raw custom
// text, objects with other keys, or incomplete JSON.
func UnwrapApplyPatchHistory(arguments string) string {
	root := gjson.Parse(arguments)
	if !root.IsObject() || !gjson.Valid(arguments) {
		return arguments
	}
	var input string
	count := 0
	root.ForEach(func(key, value gjson.Result) bool {
		count++
		if key.Str != "input" || value.Type != gjson.String {
			count = 2
			return false
		}
		input = value.Str
		return count == 1
	})
	if count == 1 {
		return input
	}
	return arguments
}
