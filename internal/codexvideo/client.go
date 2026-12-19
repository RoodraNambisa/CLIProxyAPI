package codexvideo

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
	"unsafe"

	"github.com/tidwall/gjson"
)

// ClientBridge belongs to one Responses request. Feed events in wire order.
// Retain only tool descriptors, IDs, integrity checks and stream correlation keys.
type ClientBridge struct {
	metadata, read string
	tool, choice   string
	directChoice   string
	videos         map[string]bool
	calls          map[string]bool
	checks         [][sha256.Size]byte
	stream         map[string]bool
	hasModel       bool
}

const (
	// The local transport budget includes JSON, all replayed media and tool schemas.
	clientBodyLimit  = 128 << 20
	clientCallLimit  = 256
	clientFrameLimit = 1024
	clientIDLimit    = 256
	clientArgsLimit  = 4096
)

var (
	errClientLimit    = turnError{"client video request exceeds the local size or item limit"}
	errClientReplay   = turnError{"Codex client video requires full input history, including the video references, prior output and matching results in call order, without previous_response_id"}
	errClientRequest  = turnError{"expected one video_read tool and user input_video_reference with execution client and video_id"}
	errClientFiltered = turnError{"client video tools, references or replay data changed in the final payload"}
	errClientCall     = turnError{"invalid client video call or unknown video_id"}
)

// Use literal JSON spans so a large media history is copied only once per
// rewrite, regardless of the number of calls. All offsets are local to body.
type clientEdit struct {
	start, end int
	raw        string
}

type clientEdits []clientEdit

func (e *clientEdits) replace(v gjson.Result, raw string) {
	*e = append(*e, clientEdit{v.Index, v.Index + len(v.Raw), raw})
}

func (e clientEdits) apply(body []byte) ([]byte, error) {
	if len(e) == 0 {
		return body, nil
	}
	slices.SortFunc(e, func(a, b clientEdit) int { return cmp.Compare(a.start, b.start) })
	size := len(body)
	for _, edit := range e {
		size += len(edit.raw) - (edit.end - edit.start)
	}
	if size < 0 || size > clientBodyLimit {
		return nil, errClientLimit
	}
	out := make([]byte, 0, size)
	offset := 0
	for _, edit := range e {
		if edit.start < offset || edit.end < edit.start || edit.end > len(body) {
			return nil, errClientRequest
		}
		out = append(out, body[offset:edit.start]...)
		out = append(out, edit.raw...)
		offset = edit.end
	}
	return append(out, body[offset:]...), nil
}

// Bound allocations even for arrays containing millions of small values.
func clientList(v gjson.Result, limit int) ([]gjson.Result, error) {
	if !v.IsArray() {
		return nil, errClientRequest
	}
	var items []gjson.Result
	v.ForEach(func(_, item gjson.Result) bool {
		items = append(items, item)
		return len(items) <= limit
	})
	if len(items) > limit {
		return nil, errClientLimit
	}
	return items, nil
}

func clientObject(v gjson.Result) bool {
	if !v.IsObject() {
		return false
	}
	seen := make(map[string]bool)
	ok := true
	v.ForEach(func(k, _ gjson.Result) bool {
		ok = len(seen) < 256 && !seen[k.Str]
		seen[k.Str] = true
		return ok
	})
	return ok
}

// Read-only view, scoped to one method call. Clone retained IDs so neither
// an oversized ordinary request nor a media payload needs a second backing copy.
func clientView(body []byte) gjson.Result {
	return gjson.Parse(unsafe.String(unsafe.SliceData(body), len(body)))
}

// PrepareClient lowers only the native client-executed video protocol.
// Hosted requests and ordinary functions with video-like names pass through.
func PrepareClient(body []byte) ([]byte, *ClientBridge, error) {
	switch Inspect(body) {
	case Invalid:
		return nil, nil, errClientRequest
	case Client:
	default:
		return body, nil, nil
	}
	root := clientView(body)
	if len(body) > clientBodyLimit {
		return nil, nil, errClientLimit
	}
	if !json.Valid(body) || !utf8.Valid(body) || !clientObject(root) {
		return nil, nil, errClientRequest
	}
	if !clientStatelessInput(root) {
		return nil, nil, errClientReplay
	}
	input, err := clientList(root.Get("input"), 4096)
	if err != nil {
		return nil, nil, err
	}
	tools, err := clientList(root.Get("tools"), 256)
	if err != nil {
		return nil, nil, err
	}
	b := &ClientBridge{videos: make(map[string]bool), calls: make(map[string]bool), hasModel: root.Get("model").Exists()}
	var edits clientEdits
	if err = b.prepareTools(root.Get("tool_choice"), tools, input, &edits); err != nil {
		return nil, nil, err
	}
	if err = b.prepareInput(input, &edits); err != nil {
		return nil, nil, err
	}
	if err = clientStateless(root, &edits); err != nil {
		return nil, nil, err
	}
	out, err := edits.apply(body)
	if err != nil {
		return nil, nil, err
	}
	return out, b, nil
}

// ClientRequiresNative reports whether a client video request relies on
// upstream conversation state that the stateless OAuth bridge cannot use.
func ClientRequiresNative(body []byte) bool {
	return !clientStatelessInput(clientView(body))
}

func clientStatelessInput(root gjson.Result) bool {
	prev := root.Get("previous_response_id")
	return (prev.Type == gjson.Null || prev.Type == gjson.String && prev.Str == "") && root.Get("conversation").Type == gjson.Null
}

func clientStateless(root gjson.Result, edits *clientEdits) error {
	var prefix string
	if store := root.Get("store"); store.Exists() {
		edits.replace(store, "false")
	} else {
		prefix = `"store":false,`
	}
	const encrypted = "reasoning.encrypted_content"
	include := root.Get("include")
	if !include.Exists() {
		prefix += `"include":["reasoning.encrypted_content"],`
	} else if include.Type == gjson.Null {
		edits.replace(include, `["reasoning.encrypted_content"]`)
	} else {
		list, err := clientList(include, 256)
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(list, func(v gjson.Result) bool { return v.Str == encrypted }) {
			tail := `"reasoning.encrypted_content"`
			if len(list) > 0 {
				tail = "," + tail
			}
			edits.replace(gjson.Result{Index: include.Index + len(include.Raw) - 1}, tail)
		}
	}
	if prefix != "" {
		edits.replace(gjson.Result{Index: root.Index + 1}, prefix)
	}
	return nil
}

func clientID(id string) bool {
	return len(id) > 0 && len(id) <= clientIDLimit && strings.TrimSpace(id) == id && !strings.ContainsFunc(id, func(r rune) bool { return r < 32 || r == 127 })
}

func clientText(s string) string {
	raw, _ := json.Marshal(s)
	return string(raw)
}

func clientReference(id string) string {
	return "[Client video with video_id " + clientText(id) + ". Use the video tools to inspect it before answering.]"
}

// Store hashes instead of retaining media, diagnostics or a pointer into body.
// Only the fields consumed by the model participate, independent of JSON order.
func clientFingerprint(v gjson.Result) [sha256.Size]byte {
	h := sha256.New()
	field := func(s string) {
		h.Write([]byte(strconv.Itoa(len(s))))
		h.Write([]byte{':'})
		// The hash consumes the bytes synchronously and never modifies s.
		h.Write(unsafe.Slice(unsafe.StringData(s), len(s)))
	}
	field(v.Get("type").Str)
	field(v.Get("call_id").Str)
	field(v.Get("name").Str)
	field(v.Get("namespace").Str)
	field(v.Get("arguments").Str)
	field(v.Get("text").Str)
	output := v.Get("output")
	if output.IsArray() {
		valid := true
		output.ForEach(func(i, part gjson.Result) bool {
			if i.Int() >= 2*(clientFrameLimit+1) || !clientObject(part) {
				valid = false
				return false
			}
			field(part.Get("type").Str)
			field(part.Get("text").Str)
			field(part.Get("image_url").Str)
			field(part.Get("audio_url").Str)
			return true
		})
		if !valid {
			return [sha256.Size]byte{}
		}
	} else {
		field(output.Str)
	}
	return [sha256.Size]byte(h.Sum(nil))
}

// Validate checks the post-policy payload without putting filtered fields back.
func (b *ClientBridge) Validate(body []byte) error {
	if b == nil {
		return nil
	}
	if len(body) > clientBodyLimit || !json.Valid(body) || !utf8.Valid(body) {
		return errClientFiltered
	}
	root := clientView(body)
	if !clientObject(root) || !b.validTools(root.Get("tools")) || !clientStatelessInput(root) ||
		root.Get("store").Type != gjson.False || !root.Get(`include.#(=="reasoning.encrypted_content")`).Exists() ||
		b.hasModel && strings.TrimSpace(root.Get("model").Str) == "" {
		return errClientFiltered
	}
	input, err := clientList(root.Get("input"), 4096)
	if err != nil {
		return errClientFiltered
	}
	checks := b.checks
	match := func(v gjson.Result) bool {
		if len(checks) == 0 || !clientObject(v) || checks[0] != clientFingerprint(v) {
			return false
		}
		checks = checks[1:]
		return true
	}
	for _, item := range input {
		switch item.Get("type").Str {
		case "function_call", "function_call_output":
			if b.calls[item.Get("call_id").Str] || b.internal(item) {
				if !match(item) {
					return errClientFiltered
				}
			}
		case "", "message":
			if item.Get("role").Str != "user" || !item.Get("content").IsArray() || !clientObject(item) {
				continue
			}
			parts, err := clientList(item.Get("content"), 16384)
			if err != nil {
				return errClientFiltered
			}
			for _, part := range parts {
				if part.Get("type").Str == "input_text" && strings.HasPrefix(part.Get("text").Str, "[Client video with video_id ") {
					// Ordinary user text may also begin with the marker.
					match(part)
				}
			}
		}
	}
	if len(checks) != 0 {
		return errClientFiltered
	}
	return nil
}
