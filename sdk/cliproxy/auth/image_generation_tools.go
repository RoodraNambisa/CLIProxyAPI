package auth

import (
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
)

// PayloadHasImageGenerationTool reports whether a request contains a supported Codex image tool form.
func PayloadHasImageGenerationTool(payload []byte) bool {
	return imageToolsIn(payload).hasImage()
}

// imageToolPayload is a read-only view used only during one predicate call.
// An empty view rules out image generation.
type imageToolPayload string

func (p imageToolPayload) hasImage() bool {
	for tool := range p.declarations {
		if ToolHasImageGeneration(tool) {
			return true
		}
	}
	return false
}

// PayloadMaySelectImageGenerationTool reports whether the declared image tool
// remains selectable after applying an explicit tool_choice.
func PayloadMaySelectImageGenerationTool(payload []byte) bool {
	body := imageToolsIn(payload)
	if !body.hasImage() {
		return false
	}
	choice := body.choice()
	if !choice.Exists() {
		return true
	}
	if choice.Type == gjson.String {
		switch strings.ToLower(strings.TrimSpace(choice.String())) {
		case "", "auto", "required", "image_generation":
			return true
		default:
			return false
		}
	}
	if !choice.IsObject() {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(choice.Get("type").String()), "allowed_tools") {
		return allowedToolsContainImageGeneration(choice)
	}
	return ToolChoiceSelectsImageGeneration(choice)
}

// PayloadExplicitlySelectsImageGenerationTool reports whether a request forces
// one of the supported image generation forms.
func PayloadExplicitlySelectsImageGenerationTool(payload []byte) bool {
	body := imageToolsIn(payload)
	if body == "" {
		return false
	}
	choice := body.choice()
	if choice.IsObject() {
		if strings.EqualFold(strings.TrimSpace(choice.Get("type").String()), "namespace") {
			return body.forcesImageNamespace(choice)
		}
		return ToolChoiceSelectsImageGeneration(choice) && body.hasImage()
	}
	if choice.Type != gjson.String ||
		!strings.EqualFold(strings.TrimSpace(choice.String()), "required") {
		return false
	}
	// Required forces generation only when there is exactly one declaration
	// across both the root and historical tool lists.
	found := false
	for tool := range body.declarations {
		if found || !toolForcesImageGeneration(tool) {
			return false
		}
		found = true
	}
	return found
}

// PayloadForcesHostedImageGeneration only considers provider-hosted declarations.
// A function named image_generation or a namespace member is a client tool.
func PayloadForcesHostedImageGeneration(payload []byte) bool {
	if !util.JSONMayContainAnyField(payload, "tool_choice") {
		return false
	}
	body := imageToolsIn(payload)
	if body == "" {
		return false
	}
	choice := body.choice()
	required := choice.Type == gjson.String && strings.EqualFold(strings.TrimSpace(choice.Str), "required")
	if !required {
		switch strings.TrimSpace(choice.Get("type").String()) {
		case "image_generation":
		case "allowed_tools":
			allowed := choice
			if nested := choice.Get("allowed_tools"); nested.IsObject() {
				allowed = nested
			}
			if !strings.EqualFold(strings.TrimSpace(allowed.Get("mode").String()), "required") {
				return false
			}
			list := allowed.Get("tools")
			if !list.IsArray() || list.Get("#").Int() == 0 {
				return false
			}
			for _, item := range list.Array() {
				if strings.TrimSpace(item.Get("type").String()) != "image_generation" {
					return false
				}
			}
		default:
			return false
		}
	}
	hosted := false
	for item := range body.declarations {
		if strings.TrimSpace(item.Get("type").String()) == "image_generation" {
			if !required {
				return true
			}
			hosted = true
		} else if required {
			return false
		}
	}
	return hosted
}

func (p imageToolPayload) forcesImageNamespace(choice gjson.Result) bool {
	if !strings.EqualFold(strings.TrimSpace(choice.Get("name").String()), "image_gen") {
		return false
	}
	for tool := range p.declarations {
		if !strings.EqualFold(strings.TrimSpace(tool.Get("type").String()), "namespace") ||
			!strings.EqualFold(strings.TrimSpace(tool.Get("name").String()), "image_gen") {
			continue
		}
		return toolForcesImageGeneration(tool)
	}
	return false
}

const (
	largeToolPayload = 1 << 10
	toolQuoteBudget  = 128
)

func imageToolsIn(payload []byte) imageToolPayload {
	// GJSON results reference this slice. No view escapes a public predicate.
	body := unsafe.String(unsafe.SliceData(payload), len(payload))
	if len(body) >= largeToolPayload && !mayHaveToolEntries(body) {
		return ""
	}
	// Native tools, image_gen.imagegen and the image_gen namespace all
	// require "_gen". Only a Unicode escape starting with \u00 can
	// synthesize one of those ASCII bytes. Start at '_' to avoid scanning
	// every occurrence of 'i' in prose.
	if !strings.Contains(body, "_gen") {
		// Look for digits first in text with many escaped quotes.
		slash := strings.IndexByte(body, '\\')
		if slash < 0 || !strings.Contains(body[slash:], "00") || !strings.Contains(body[slash:], `\u00`) {
			return ""
		}
	}
	if !util.JSONMayContainAnyField(payload, "tools") {
		return ""
	}
	return imageToolPayload(imageToolEnvelope(body))
}

// A single long text value often sits between the fields GJSON needs.
// Omit it only from this local lookup, never from the forwarded request.
// Only consider fields whose string values no predicate inspects.
// Keep array-valued input and all declaration and choice fields intact.
func imageToolEnvelope(body string) string {
	const edge = 2 << 10
	if len(body) < 32<<10 {
		return body
	}
	// Find the unescaped quotes bounding the middle of the payload.
	// Allow the surrounding fields plus one quote per 32 bytes of text.
	// On denser input a regular parse is faster.
	start, end, offset := -1, -1, 0
	for quotes := 0; quotes < toolQuoteBudget+offset/32; quotes++ {
		q := strings.IndexByte(body[offset:], '"')
		if q < 0 {
			return body
		}
		q += offset
		offset = q + 1
		slashes := 0
		for i := q - 1; i >= 0 && body[i] == '\\'; i-- {
			slashes++
		}
		if slashes%2 != 0 {
			continue
		}
		if q >= edge {
			end = q
			break
		}
		start = q
	}
	if start < 1 || end < len(body)-edge {
		return body
	}
	left := strings.TrimRight(body[:start], " \t\r\n")
	if len(left) == 0 || left[len(left)-1] != ':' {
		return body
	}
	key := strings.TrimRight(left[:len(left)-1], " \t\r\n")
	if !strings.HasSuffix(key, `"input"`) && !strings.HasSuffix(key, `"content"`) &&
		!strings.HasSuffix(key, `"text"`) && !strings.HasSuffix(key, `"instructions"`) {
		return body
	}
	start++
	// "!" cannot be a token outside a string. Validate only the bounded
	// envelope, preserving the original key order and duplicate keys.
	compact := body[:start] + "!" + body[end:]
	if !gjson.Valid(compact) {
		return body
	}
	return compact
}

// A sparse request often consists almost entirely of one long string.
// Visit every possible opening quote, including nested or escaped ones.
// Only rule out absent or empty lists. A root [] can still be followed
// by a declaration inside an additional_tools input item.
// Switch to the general path for ambiguous keys and quote-dense payloads.
func mayHaveToolEntries(body string) bool {
	const key = "tools"
	for range toolQuoteBudget {
		i := strings.IndexByte(body, '"')
		if i < 0 {
			return false
		}
		body = body[i+1:]
		if len(body) <= len(key) {
			return false
		}
		// The first 't' can only be literal or encoded as \u0074.
		if strings.HasPrefix(body, `\u0074`) || body[0] == 't' && strings.IndexByte(body[:len(key)], '\\') >= 0 {
			return true
		}
		if !strings.HasPrefix(body, key) {
			continue
		}
		if body[len(key)] != '"' {
			return true
		}
		tail := body[len(key)+1:]
		for _, token := range []byte(":[]") {
			tail = strings.TrimLeft(tail, " \t\r\n")
			if len(tail) == 0 || tail[0] != token {
				return true
			}
			tail = tail[1:]
		}
	}
	return true
}

func (p imageToolPayload) choice() gjson.Result {
	body := string(p)
	if len(body) >= largeToolPayload && !strings.Contains(body, "_choice") && !strings.Contains(body, `\u`) {
		return gjson.Result{}
	}
	return gjson.Get(body, "tool_choice")
}

// Keep GJSON's array semantics for malformed requests. Stop as soon as
// the predicate is decided, before traversing any remaining input.
func (p imageToolPayload) declarations(yield func(gjson.Result) bool) {
	if p == "" {
		return
	}
	body := string(p)
	if tools := gjson.Get(body, "tools"); tools.IsArray() {
		for _, tool := range tools.Array() {
			if !yield(tool) {
				return
			}
		}
	}
	// Check the sparse suffix before looking for the entire discriminator.
	if !strings.Contains(body, `\u`) &&
		(!strings.Contains(body, "_tools") || !strings.Contains(body, "additional_tools")) {
		return
	}
	input := gjson.Get(body, "input")
	if !input.IsArray() {
		return
	}
	for _, item := range input.Array() {
		if item.Get("type").String() != "additional_tools" {
			continue
		}
		if tools := item.Get("tools"); tools.IsArray() {
			for _, tool := range tools.Array() {
				if !yield(tool) {
					return
				}
			}
		}
	}
}

func allowedToolsContainImageGeneration(choice gjson.Result) bool {
	for _, path := range []string{"tools", "allowed_tools.tools"} {
		for _, tool := range choice.Get(path).Array() {
			if ToolHasImageGeneration(tool) {
				return true
			}
		}
	}
	return false
}

func toolForcesImageGeneration(tool gjson.Result) bool {
	if !ToolHasImageGeneration(tool) {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(tool.Get("type").String()), "namespace") {
		return true
	}
	nestedTools := tool.Get("tools").Array()
	return len(nestedTools) == 1 && IsImageGenerationNamespaceMember(nestedTools[0])
}

// ToolChoiceSelectsImageGeneration reports whether an explicit tool choice
// selects one of the supported image generation forms.
func ToolChoiceSelectsImageGeneration(choice gjson.Result) bool {
	switch strings.TrimSpace(choice.Get("type").String()) {
	case "image_generation":
		return true
	case "function":
		return imageGenerationFunctionName(choice) == "image_gen.imagegen"
	case "namespace":
		return strings.TrimSpace(choice.Get("name").String()) == "image_gen"
	default:
		return false
	}
}

// ToolHasImageGeneration reports whether one tool entry exposes Codex image generation.
func ToolHasImageGeneration(tool gjson.Result) bool {
	switch tool.Get("type").String() {
	case "image_generation":
		return true
	case "function":
		return imageGenerationFunctionName(tool) == "image_gen.imagegen"
	case "namespace":
		if strings.TrimSpace(tool.Get("name").String()) != "image_gen" {
			return false
		}
		for _, nestedTool := range tool.Get("tools").Array() {
			if IsImageGenerationNamespaceMember(nestedTool) {
				return true
			}
		}
	}
	return false
}

// IsImageGenerationNamespaceMember reports whether a function is image_gen.imagegen inside its namespace.
func IsImageGenerationNamespaceMember(tool gjson.Result) bool {
	return tool.Get("type").String() == "function" && imageGenerationFunctionName(tool) == "imagegen"
}

func imageGenerationFunctionName(tool gjson.Result) string {
	name := strings.TrimSpace(tool.Get("name").String())
	if name == "" {
		name = strings.TrimSpace(tool.Get("function.name").String())
	}
	return name
}
