package helps

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot/jsondoc"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
)

// The v6 Claude converters consume a sequence of events even for flat replies.
func CopilotClaudeEvents(raw []byte) []byte {
	var out bytes.Buffer
	emit := func(event map[string]any) {
		b, _ := json.Marshal(event)
		out.WriteString("data: ")
		out.Write(b)
		out.WriteString("\n\n")
	}
	root := gjson.ParseBytes(raw)
	message := jsondoc.NewDoc(raw)
	_ = message.SetRaw("content", "[]")
	emit(map[string]any{"type": "message_start", "message": json.RawMessage(message.Bytes())})
	for i, block := range root.Get("content").Array() {
		item := jsondoc.NewDocString(block.Raw)
		var delta map[string]any
		switch block.Get("type").String() {
		case "text":
			_ = item.Set("text", "")
			delta = map[string]any{"type": "text_delta", "text": block.Get("text").String()}
		case "thinking":
			_ = item.Set("thinking", "")
			delta = map[string]any{"type": "thinking_delta", "thinking": block.Get("thinking").String()}
		case "tool_use":
			_ = item.SetRaw("input", "{}")
			delta = map[string]any{"type": "input_json_delta", "partial_json": block.Get("input").Raw}
		}
		emit(map[string]any{"type": "content_block_start", "index": i, "content_block": json.RawMessage(item.Bytes())})
		if delta != nil {
			emit(map[string]any{"type": "content_block_delta", "index": i, "delta": delta})
		}
		emit(map[string]any{"type": "content_block_stop", "index": i})
	}
	emit(map[string]any{"type": "message_delta", "delta": map[string]any{"stop_reason": root.Get("stop_reason").String()}, "usage": root.Get("usage").Value()})
	emit(map[string]any{"type": "message_stop"})
	return out.Bytes()
}

// Preserve media through the v6 translators, which otherwise convert tool
// results to strings or move their images to separate messages too early.
func copilotDetachToolMedia(raw []byte, from translator.Format) ([]byte, map[string]any) {
	if !bytes.Contains(raw, []byte("image")) {
		return raw, nil
	}
	doc := jsondoc.NewDoc(raw)
	var media map[string]any
	save := func(path, id string, content gjson.Result) {
		if id == "" || content.Type == gjson.String {
			return
		}
		var parts []any
		found := false
		for _, part := range content.Array() {
			switch part.Get("type").String() {
			case "input_text", "text":
				parts = append(parts, map[string]string{"type": "text", "text": part.Get("text").String()})
			case "image", "input_image":
				url := part.Get("image_url").String()
				if part.Get("source.type").String() == "base64" {
					url = "data:" + part.Get("source.media_type").String() + ";base64," + part.Get("source.data").String()
				} else if v := part.Get("source.url"); v.Exists() {
					url = v.String()
				}
				if url == "" {
					return
				}
				parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]string{"url": url}, "description": part.Get("description").String()})
				found = true
			default:
				parts = append(parts, json.RawMessage(part.Raw))
			}
		}
		if found {
			if media == nil {
				media = make(map[string]any)
			}
			media[id] = parts
			_ = doc.Set(path, "")
		}
	}
	if from == translator.FormatClaude {
		for i, msg := range gjson.GetBytes(raw, "messages").Array() {
			for j, part := range msg.Get("content").Array() {
				if part.Get("type").String() == "tool_result" {
					save(fmt.Sprintf("messages.%d.content.%d.content", i, j), part.Get("tool_use_id").String(), part.Get("content"))
				}
			}
		}
	} else {
		for i, item := range gjson.GetBytes(raw, "input").Array() {
			if item.Get("type").String() == "function_call_output" {
				save(fmt.Sprintf("input.%d.output", i), item.Get("call_id").String(), item.Get("output"))
			}
		}
	}
	return doc.Bytes(), media
}
func copilotRestoreToolMedia(wire []byte, media map[string]any) []byte {
	if len(media) == 0 {
		return wire
	}
	doc := jsondoc.NewDoc(wire)
	msgs := doc.Get("messages").Array()
	for i, msg := range msgs {
		if msg.Get("role").String() != "assistant" {
			continue
		}
		order := make(map[string]int)
		for k, call := range msg.Get("tool_calls").Array() {
			order[call.Get("id").String()] = k
		}
		j := i + 1
		for j < len(msgs) && msgs[j].Get("role").String() == "tool" {
			j++
		}
		batch := msgs[i+1 : j]
		slices.SortStableFunc(batch, func(a, b gjson.Result) int {
			return order[a.Get("tool_call_id").String()] - order[b.Get("tool_call_id").String()]
		})
	}
	out := make([]json.RawMessage, len(msgs))
	for i, m := range msgs {
		out[i] = json.RawMessage(m.Raw)
		if parts, ok := media[m.Get("tool_call_id").String()]; ok && m.Get("role").String() == "tool" {
			item := jsondoc.NewDocString(m.Raw)
			_ = item.Set("content", parts)
			out[i] = item.Bytes()
		}
	}
	_ = doc.Set("messages", out)
	return doc.Bytes()
}

type CopilotChatCustomTools struct{ patches map[string]bool }

func (c *CopilotChatCustomTools) Normalize(data []byte) []byte {
	if !bytes.Contains(data, []byte("custom_tool_call")) {
		return data
	}
	doc := jsondoc.NewDoc(data)
	id := doc.Get("item_id").String()
	switch doc.Get("type").String() {
	case "response.output_item.added", "response.output_item.done":
		if doc.Get("item.type").String() != "custom_tool_call" {
			return data
		}
		id = doc.Get("item.id").String()
		if doc.Get("item.name").String() == "apply_patch" {
			if c.patches == nil {
				c.patches = make(map[string]bool)
			}
			c.patches[id] = true
		}
		_ = doc.Set("item.type", "function_call")
		_ = doc.Set("item.arguments", doc.Get("item.input").String())
	case "response.custom_tool_call_input.delta":
		if c.patches[id] {
			return nil
		}
		_ = doc.Set("type", "response.function_call_arguments.delta")
	case "response.custom_tool_call_input.done":
		arg := doc.Get("input").String()
		if c.patches[id] {
			b, _ := json.Marshal(map[string]string{"input": arg})
			arg = string(b)
		}
		_ = doc.Set("type", "response.function_call_arguments.done")
		_ = doc.Set("arguments", arg)
	}
	return doc.Bytes()
}
