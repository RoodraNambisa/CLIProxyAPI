package helps

import (
	"net/url"
	"strings"
	"unsafe"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func isChatGPTCodexTarget(baseURL string) bool {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return true
	}
	return strings.EqualFold(strings.TrimRight(u.Hostname(), "."), "chatgpt.com") && strings.HasPrefix(u.Path+"/", "/backend-api/codex/")
}

// FilterCodexInclude applies the capability of the selected endpoint after
// payload policy. Preserve the v6 order and an explicit admin removal.
func FilterCodexInclude(body []byte, baseURL string) []byte {
	include := gjson.Get(unsafe.String(unsafe.SliceData(body), len(body)), "include")
	if !include.IsArray() || include.Raw == `["reasoning.encrypted_content"]` {
		return body
	}
	var kept [9]string
	count := 0
	changed := false
	chatGPT := isChatGPTCodexTarget(baseURL)
	include.ForEach(func(_, entry gjson.Result) bool {
		switch entry.Str {
		case "reasoning.encrypted_content", "output.encrypted_content", "web_search_call.action.sources", "web_search_call.results":
		case "file_search_call.results", "message.input_image.image_url", "computer_call_output.output.image_url", "code_interpreter_call.outputs", "message.output_text.logprobs":
			if chatGPT {
				changed = true
				return true
			}
		default:
			changed = true
			return true
		}
		for _, name := range kept[:count] {
			if name == entry.Str {
				changed = true
				return true
			}
		}
		kept[count] = entry.Str
		count++
		return true
	})
	if !changed {
		return body
	}
	out, err := sjson.SetBytes(body, "include", kept[:count])
	if err != nil {
		return body
	}
	return out
}
