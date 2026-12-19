package codexvideo

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
)

// Nullable fields allow the strict schema to describe audio-only reads and
// frames without a crop or a resize. The public wire format omits unused fields.
const clientMetadataSchema = `{
  "type":"object","additionalProperties":false,"required":["video_id"],
  "properties":{"video_id":{"type":"string"}}
}`

const clientReadSchema = `{
  "type":"object","additionalProperties":false,
  "required":["video_id","start_seconds","end_seconds","modalities","frames","compression"],
  "properties":{
    "video_id":{"type":"string"},
    "start_seconds":{"type":"number"},
    "end_seconds":{"type":"number"},
    "modalities":{"type":"array","items":{"type":"string","enum":["frames","audio"]}},
    "frames":{
      "type":["object","null"],"additionalProperties":false,"required":["fps","size","crop"],
      "properties":{
        "fps":{"type":"number"},
        "size":{
          "type":["object","null"],"additionalProperties":false,"required":["width","height"],
          "properties":{"width":{"type":"integer"},"height":{"type":"integer"}}
        },
        "crop":{
          "type":["object","null"],"additionalProperties":false,"required":["x","y","width","height"],
          "properties":{"x":{"type":"integer"},"y":{"type":"integer"},"width":{"type":"integer"},"height":{"type":"integer"}}
        }
      }
    },
    "compression":{"type":["number","null"]}
  }
}`

func clientCompact(raw string) string {
	var buf bytes.Buffer
	_ = json.Compact(&buf, []byte(raw))
	return buf.String()
}

func clientTool(name, description, schema string) string {
	return `{"type":"function","name":` + clientText(name) + `,"description":` + clientText(description) + `,"strict":true,"parameters":` + clientCompact(schema) + `}`
}

func (b *ClientBridge) internal(v gjson.Result) bool {
	name := v.Get("name").Str
	return name != "" && v.Get("namespace").Str == "" && (name == b.metadata || name == b.read)
}

func (b *ClientBridge) prepareTools(choice gjson.Result, tools, input []gjson.Result, edits *clientEdits) error {
	var video gjson.Result
	used := make(map[string]bool)
	for _, tool := range tools {
		if !clientObject(tool) {
			return errClientRequest
		}
		if tool.Get("type").Str == "video_read" {
			if video.Exists() || len(tool.Raw) > clientArgsLimit {
				return errClientRequest
			}
			video = tool
		}
		used[tool.Get("name").Str] = true
	}
	if !video.Exists() {
		return errClientRequest
	}
	for _, item := range input {
		if item.Get("type").Str == "function_call" {
			used[item.Get("name").Str] = true
		}
	}
	unique := func(base string) string {
		name := base
		for i := 1; used[name]; i++ {
			name = base + "_" + strconv.Itoa(i)
		}
		return name
	}
	b.metadata = unique("cpa_video_metadata")
	b.read = unique("cpa_video_read")
	b.tool = clientCompact(video.Raw)
	meta := clientTool(b.metadata, "Get duration, source dimensions, fps and audio availability for an attached client video. Use its exact video_id.", clientMetadataSchema)
	read := clientTool(b.read, "Ask the client for frames and/or audio from an attached video in seconds [start_seconds, end_seconds). Use its exact video_id. Request short segments. For frames specify fps, optional crop in source pixels from top left, then optional size. Use null for unused fields. Compression is in [0,1].", clientReadSchema)
	edits.replace(video, meta+","+read)

	if !choice.IsObject() {
		return nil
	}
	pair := `{"type":"function","name":` + clientText(b.metadata) + `},{"type":"function","name":` + clientText(b.read) + `}`
	var selection gjson.Result
	switch choice.Get("type").Str {
	case "video_read":
		b.directChoice = `{"type":"allowed_tools","mode":"required","tools":[` + pair + `]}`
		selection = choice
		edits.replace(choice, b.directChoice)
	case "allowed_tools":
		list, err := clientList(choice.Get("tools"), 256)
		if err != nil {
			return err
		}
		for _, item := range list {
			if item.Get("type").Str == "video_read" {
				edits.replace(item, pair)
				selection = item
			}
		}
		if !selection.Exists() {
			return nil
		}
	default:
		return nil
	}
	if len(choice.Raw) > 16384 {
		return errClientLimit
	}
	// Never retain other selections that a later tool policy may remove.
	b.choice = clientCompact(selection.Raw)
	return nil
}

func (b *ClientBridge) validTools(v gjson.Result) bool {
	tools, err := clientList(v, 512)
	if err != nil {
		return false
	}
	required := map[string]string{b.metadata: clientMetadataSchema, b.read: clientReadSchema}
	for _, tool := range tools {
		if !b.internal(tool) {
			continue
		}
		name := tool.Get("name").Str
		schema, ok := required[name]
		if !ok || len(tool.Raw) > 16384 || !clientObject(tool) || tool.Get("type").Str != "function" || tool.Get("strict").Type != gjson.True {
			return false
		}
		var expected, actual any
		if json.Unmarshal([]byte(schema), &expected) != nil || json.Unmarshal([]byte(tool.Get("parameters").Raw), &actual) != nil || !reflect.DeepEqual(actual, expected) {
			return false
		}
		delete(required, name)
	}
	return len(required) == 0
}

// Collapse only the injected pair. Keep the effective order and contents
// of unrelated tools, including changes made by the executor's policy.
func (b *ClientBridge) restoreToolList(list gjson.Result, video string, edits *clientEdits) error {
	tools, err := clientList(list, 512)
	if err != nil {
		return err
	}
	found := false
	var raw []string
	for _, tool := range tools {
		if tool.Get("type").Str == "function" && b.internal(tool) {
			if !found {
				raw = append(raw, video)
			}
			found = true
		} else {
			raw = append(raw, tool.Raw)
		}
	}
	if found {
		edits.replace(list, "["+strings.Join(raw, ",")+"]")
	}
	return nil
}

func (b *ClientBridge) restoreTools(root gjson.Result, edits *clientEdits) error {
	if v := root.Get("tools"); v.IsArray() {
		if err := b.restoreToolList(v, b.tool, edits); err != nil {
			return err
		}
	}
	choice := root.Get("tool_choice")
	if !choice.IsObject() {
		return nil
	}
	video := b.choice
	if video == "" {
		video = `{"type":"video_read"}`
	}
	if choice.Get("type").Str == "function" && b.internal(choice) {
		edits.replace(choice, video)
	} else if list := choice.Get("tools"); choice.Get("type").Str == "allowed_tools" && list.IsArray() {
		// Only the unchanged required pair represents a direct public choice.
		if b.directChoice != "" && len(choice.Raw) <= 16384 &&
			(choice.Raw == b.directChoice || reflect.DeepEqual(choice.Value(), gjson.Parse(b.directChoice).Value())) {
			edits.replace(choice, video)
			return nil
		}
		return b.restoreToolList(list, video, edits)
	}
	return nil
}
