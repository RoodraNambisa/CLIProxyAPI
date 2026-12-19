package openai

import (
	"encoding/json"
	"strings"

	"github.com/tidwall/gjson"
)

// Only upstream response items pass through here. Client input, including
// cached tool results, must round-trip with its metadata intact.
func responsesWebsocketReplaySanitizedItem(raw string) string {
	const passthrough = "internal_chat_message_metadata_passthrough"
	if !strings.Contains(raw, `\u`) && (!strings.Contains(raw, passthrough) || !strings.Contains(raw, "content_token_count")) {
		return raw
	}
	item := gjson.Parse(raw)
	if !item.IsObject() || !json.Valid([]byte(raw)) {
		return raw
	}
	cleaned := rewriteWebsocketReplayObject(item, func(key string, value gjson.Result) string {
		if key != passthrough || !value.IsObject() {
			return value.Raw
		}
		return rewriteWebsocketReplayObject(value, func(key string, field gjson.Result) string {
			if key == "content_token_count" {
				return ""
			}
			return field.Raw
		})
	})
	if cleaned == "" {
		return "{}"
	}
	return cleaned
}

// Match decoded keys, including escaped spellings and duplicate members.
// An empty replacement removes a member. Preserve original values and order.
func rewriteWebsocketReplayObject(obj gjson.Result, rewrite func(string, gjson.Result) string) string {
	var out strings.Builder
	// Borrow the original prefix until the first edit. An escaped string
	// elsewhere in a large item should not force a copy of that item.
	prefixEnd := 1
	obj.ForEach(func(key, value gjson.Result) bool {
		raw := rewrite(key.Str, value)
		if out.Len() == 0 {
			if raw == value.Raw {
				prefixEnd = value.Index - obj.Index + len(value.Raw)
				return true
			}
			out.Grow(len(obj.Raw))
			out.WriteString(obj.Raw[:prefixEnd])
		}
		if raw == "" {
			return true
		}
		if out.Len() > 1 {
			out.WriteByte(',')
		}
		out.WriteString(key.Raw)
		out.WriteByte(':')
		out.WriteString(raw)
		return true
	})
	if out.Len() == 0 {
		return obj.Raw
	}
	if out.Len() == 1 {
		return ""
	}
	out.WriteByte('}')
	return out.String()
}
