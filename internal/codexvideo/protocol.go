package codexvideo

import (
	"bytes"
	"strings"

	"github.com/tidwall/gjson"
)

// Mode distinguishes local uploads from upstream file IDs and application
// supplied media. Never interpret a function called "video_read" as a tool.
type Mode uint8

const (
	None Mode = iota
	Native
	Client
	Staged
	Invalid
)

// Only a JSON field value can select a video protocol. Searching for the
// colon avoids parsing prompts containing the word video or escaped examples.
// Escaped ASCII in a type value must take the full schema check.
func hasVideoMarker(body []byte) bool {
	if !bytes.Contains(body, []byte("video")) && !bytes.Contains(body, []byte(`\u00`)) {
		return false
	}
	for {
		colon := bytes.IndexByte(body, ':')
		if colon < 0 {
			return false
		}
		key, value := body[:colon], body[colon+1:]
		body = value
		for len(value) > 0 && value[0] <= ' ' {
			value = value[1:]
		}
		if len(value) == 0 || value[0] != '"' {
			continue
		}
		if !bytes.HasPrefix(value, []byte(`"input_video`)) && !bytes.HasPrefix(value, []byte(`"video_`)) && !bytes.Contains(value[:min(len(value), 18)], []byte(`\u00`)) {
			continue
		}
		// The key may also contain escaped ASCII. Its longest spelling takes
		// 26 bytes (two quotes plus four six-byte escapes).
		for len(key) > 0 && key[len(key)-1] <= ' ' {
			key = key[:len(key)-1]
		}
		if bytes.HasSuffix(key, []byte(`"type"`)) || bytes.Contains(key[max(0, len(key)-26):], []byte(`\u00`)) {
			return true
		}
	}
}

// Inspect is a cheap negative check on ordinary text and image requests.
// Walk only schema fields, not arbitrary embedded tool arguments or prompts.
func Inspect(body []byte) Mode {
	if !hasVideoMarker(body) {
		return None
	}
	if trimmed := bytes.TrimSpace(body); len(trimmed) == 0 || trimmed[0] != '{' {
		return None
	}
	root := clientView(body)
	var video videoMode
	if tools := root.Get("tools"); tools.IsArray() {
		tools.ForEach(func(_, tool gjson.Result) bool {
			switch tool.Get("type").Str {
			case "video_read":
				if !tool.Get("file_id").Exists() && !tool.Get("video_id").Exists() {
					return video.observe(tool, false)
				}
			case "input_video", "video_url":
			default:
				return true
			}
			video.mode = Invalid
			return false
		})
	}
	// A string input may contain a large escaped JSON example. Looking up
	// an array element first skips such strings without unescaping them.
	if video.mode != Invalid && root.Get("input.0").Exists() {
		root.Get("input").ForEach(func(_, item gjson.Result) bool {
			switch item.Get("type").Str {
			case "video_metadata_call", "video_metadata_call_output", "video_read_call", "video_read_call_output":
				return video.observe(item, false)
			case "input_video_reference":
				return video.observe(item, true)
			case "input_video", "video_url":
				video.mode = Invalid
			case "", "message":
				if item.Get("content.0").Exists() {
					item.Get("content").ForEach(func(_, part gjson.Result) bool {
						switch part.Get("type").Str {
						case "input_video_reference":
							return video.observe(part, true)
						case "input_video", "video_url":
							video.mode = Invalid
							return false
						}
						return true
					})
				}
			}
			return video.mode != Invalid
		})
	}
	if video.seen && video.mode == None {
		return Invalid
	}
	return video.mode
}

// Missing execution inherits a single unambiguous mode across the request.
// A hosted call can also carry a video_id, so only references imply a mode.
type videoMode struct {
	mode   Mode
	seen   bool
	source Mode
}

func (v *videoMode) observe(item gjson.Result, reference bool) bool {
	v.seen = true
	execution := item.Get("execution")
	file, video := item.Get("file_id"), item.Get("video_id")
	if !clientObject(item) || item.Get("video_url").Exists() ||
		file.Exists() && (file.Str == "" || strings.TrimSpace(file.Str) != file.Str || video.Exists()) ||
		reference && !file.Exists() && video.Str == "" {
		v.mode = Invalid
		return false
	}
	var current Mode
	switch {
	case !execution.Exists():
	case execution.Str == "client":
		current = Client
	case execution.Str == "server":
		current = Native
	default:
		v.mode = Invalid
		return false
	}
	if file.Exists() {
		if current == Client {
			v.mode = Invalid
			return false
		}
		current = Native
		if IsLocalID(file.Str) {
			current = Staged
		}
		if v.source != None && v.source != current {
			v.mode = Invalid
			return false
		}
		v.source = current
	} else if reference {
		if current == Native {
			v.mode = Invalid
			return false
		}
		current = Client
	}
	if current != None && v.mode != None && current != v.mode && (current == Client || v.mode == Client) {
		v.mode = Invalid
		return false
	}
	v.mode = max(v.mode, current)
	return true
}

func IsLocalID(id string) bool { return strings.HasPrefix(id, fileIDPrefix) }
