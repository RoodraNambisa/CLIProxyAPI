package codexvideo

import (
	"bytes"
	"reflect"
	"slices"

	"github.com/tidwall/gjson"
)

var errNativeFiltered = turnError{"native video tools, references or history changed in the final Responses payload"}

// ValidateNative checks a Native or Client request after translation and policy
// edits. The original must be the working request that selected the route.
func ValidateNative(original, final []byte) error {
	if !gjson.ValidBytes(final) {
		return errNativeFiltered
	}
	if bytes.Equal(original, final) {
		return nil
	}
	if !gjson.ValidBytes(original) {
		return errNativeFiltered
	}
	before, after := clientView(original), clientView(final)
	if parent := before.Get("previous_response_id").Str; parent != "" && after.Get("previous_response_id").Str != parent {
		return errNativeFiltered
	}
	want, got := nativeItems(before), nativeItems(after)
	if len(want) == 0 || !slices.EqualFunc(want, got, func(a, b nativeItem) bool {
		// Avoid decoding large frame and audio outputs when the wire data
		// survived verbatim. JSON key order and escapes are insignificant.
		return a.location == b.location && (a.raw == b.raw ||
			reflect.DeepEqual(gjson.Parse(a.raw).Value(), gjson.Parse(b.raw).Value()))
	}) {
		return errNativeFiltered
	}
	return nil
}

type nativeItem struct {
	location string
	raw      string
}

// Keep the order and multiplicity of video items, independent of unrelated
// tools, message indices, reasoning, and text inserted by the executor.
func nativeItems(root gjson.Result) []nativeItem {
	var items []nativeItem
	recordTool := func(location string, item gjson.Result) {
		if item.Get("type").Str == "video_read" {
			items = append(items, nativeItem{location, item.Raw})
		}
	}
	if tools := root.Get("tools"); tools.IsArray() {
		tools.ForEach(func(_, tool gjson.Result) bool {
			recordTool("tools", tool)
			return true
		})
	}
	choice := root.Get("tool_choice")
	recordTool("tool_choice", choice)
	if allowed := choice.Get("tools"); choice.Get("type").Str == "allowed_tools" && allowed.IsArray() {
		allowed.ForEach(func(_, tool gjson.Result) bool {
			recordTool("tool_choice.tools", tool)
			return true
		})
	}
	if input := root.Get("input"); input.IsArray() {
		input.ForEach(func(_, item gjson.Result) bool {
			switch item.Get("type").Str {
			case "input_video_reference", "video_metadata_call", "video_metadata_call_output", "video_read_call", "video_read_call_output", "input_video", "video_url":
				items = append(items, nativeItem{"input", item.Raw})
			case "", "message":
				if parts := item.Get("content"); parts.IsArray() {
					parts.ForEach(func(_, part gjson.Result) bool {
						switch part.Get("type").Str {
						case "input_video_reference", "input_video", "video_url":
							items = append(items, nativeItem{"content", part.Raw})
						}
						return true
					})
				}
			}
			return true
		})
	}
	return items
}
