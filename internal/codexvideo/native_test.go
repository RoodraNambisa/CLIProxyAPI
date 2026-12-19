package codexvideo

import (
	"errors"
	"strings"
	"testing"

	"github.com/tidwall/sjson"
)

func TestValidateNativeVideoOnly(t *testing.T) {
	const original = `{
		"model":"alias","stream":false,"store":true,"previous_response_id":"resp_1",
		"tools":[{"type":"function","name":"video_read"},{"type":"video_read","execution":"client"}],
		"tool_choice":{"type":"allowed_tools","tools":[{"type":"video_read"},{"type":"function","name":"video_read"}]},
		"input":[
			{"role":"user","content":[{"type":"input_text","text":"view"},{"type":"input_video_reference","video_id":"v1","execution":"client"}]},
			{"type":"video_metadata_call","execution":"client","call_id":"c1","video_id":"v1"},
			{"type":"video_metadata_call_output","execution":"client","call_id":"c1","output":{"width":640,"height":480}},
			{"type":"video_read_call","execution":"client","call_id":"c2","video_id":"v1","frames":{"fps":1}},
			{"type":"video_read_call_output","execution":"client","call_id":"c2","output":{"frames":[{"image_url":"fixture"}]}}
		]}`
	const translated = `{
		"model":"resolved","stream":true,"store":false,"previous_response_id":"resp_\u0031","include":["reasoning.encrypted_content"],
		"tools":[{"execution":"client","type":"video\u005fread"},{"type":"web_search"}],
		"tool_choice":{"type":"allowed_tools","tools":[{"type":"web_search"},{"type":"video_read"}]},
		"input":[
			{"role":"developer","content":"instructions"},
			{"type":"message","role":"user","content":[{"video_id":"v1","type":"input_video_reference","execution":"client"}]},
			{"type":"video_metadata_call","execution":"client","call_id":"c1","video_id":"v1"},
			{"type":"video_metadata_call_output","execution":"client","call_id":"c1","output":{"height":480,"width":640}},
			{"type":"reasoning","encrypted_content":"test"},
			{"type":"video_read_call","execution":"client","call_id":"c2","video_id":"v1","frames":{"fps":1.0}},
			{"type":"video_read_call_output","execution":"client","call_id":"c2","output":{"frames":[{"image_url":"fixture"}]}}
		]}`
	if err := ValidateNative([]byte(original), []byte(translated)); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		"previous_response_id", "tools.1", "tools.1.execution", "tool_choice.tools.0",
		"input.0.content.1", "input.0.content.1.video_id", "input.1", "input.2.output.width",
		"input.3.frames.fps", "input.4.call_id", "input.4.output.frames.0.image_url",
	} {
		t.Run(path, func(t *testing.T) {
			changed, err := sjson.Delete(original, path)
			if err != nil {
				t.Fatal(err)
			}
			if err = ValidateNative([]byte(original), []byte(changed)); !errors.Is(err, errNativeFiltered) {
				t.Fatalf("deletion was not rejected: %v", err)
			}
		})
	}
}

func TestValidateNativeRepeatedItems(t *testing.T) {
	const tool = `{"type":"video_read","execution":"server"}`
	const ref = `{"type":"input_video_reference","file_id":"file-upstream","execution":"server"}`
	const first = `{"type":"video_read_call_output","call_id":"a","output":"one"}`
	const second = `{"type":"video_read_call_output","call_id":"b","output":"two"}`
	const original = `{"tools":[` + tool + "," + tool + `],"tool_choice":{"type":"video_read"},"input":[{"role":"user","content":[` + ref + "," + ref + `]},` + first + "," + second + "]}"
	if err := ValidateNative([]byte(original), []byte(original)); err != nil {
		t.Fatal(err)
	}
	for name, changed := range map[string]string{
		"tool":      strings.Replace(original, tool+",", "", 1),
		"choice":    strings.Replace(original, `"tool_choice":{"type":"video_read"}`, `"tool_choice":"auto"`, 1),
		"reference": strings.Replace(original, ref+",", "", 1),
		"file":      strings.Replace(original, "file-upstream", "file-cpav-local", 1),
		"output":    strings.Replace(original, second, first, 1),
		"order":     strings.Replace(original, first+","+second, second+","+first, 1),
		"invalid":   original[:len(original)-1],
	} {
		t.Run(name, func(t *testing.T) {
			if err := ValidateNative([]byte(original), []byte(changed)); err == nil {
				t.Fatal("accepted changed or missing video data")
			}
		})
	}
}
