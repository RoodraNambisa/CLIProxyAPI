package logpreview

import (
	"bytes"
	"encoding/json"
	"hash/maphash"
	"slices"
	"unicode/utf8"
)

const (
	maxDepth    = 64
	maxEmbedded = 4
	maxKeyBytes = 512
	maxValues   = 1 << 18
)

var (
	keySeed    = maphash.MakeSeed()
	quotedMask = []byte("\"" + redacted + "\"")
)

type field int

const (
	ordinary field = iota
	hidden
	headers
	eventType
	encodedJSON
)

func classify(name []byte) field {
	// A nested form key can itself be a credential or part of a header
	// collection. Flattening names alone loses that information at an index.
	start := 0
	for i := 0; i <= len(name); i++ {
		if i < len(name) && name[i] != '[' && name[i] != ']' && name[i] != '.' {
			continue
		}
		k := classifyFlat(name[start:i])
		if i == len(name) && start == 0 {
			return k
		}
		if k == hidden || k == headers {
			return hidden
		}
		start = i + 1
	}
	return classifyFlat(name)
}

func classifyFlat(name []byte) field {
	// Match camelCase and common separators uniformly.
	var buf [maxKeyBytes]byte
	b := buf[:0]
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			b = append(b, c)
		}
	}
	k := tokenBytes(b)
	switch string(k) {
	case "header", "headers":
		return headers
	case "type", "mimetype", "mediatype", "contenttype", "event":
		return eventType
	case "arguments", "partialjson":
		return encodedJSON
	case "auth", "authid", "oauth", "authentication", "bearer", "jwt", "pwd", "passwd",
		"authvalue", "authheader", "xauth", "proxyauth", "proxyauthenticate", "proxyauthentication",
		"authenticationinfo", "proxyauthenticationinfo", "wwwauthenticate", "xcodexturnstate",
		"passphrase", "session", "sessionid", "sig", "keyid", "keymaterial", "keyvalue", "jwtassertion",
		"queryparams", "querystring", "searchparams", "secwebsocketprotocol",
		"audio", "inputaudio", "outputaudio", "video", "file", "filedata", "inlinedata", "image", "imagedata", "audiodata", "videodata",
		"b64", "b64json", "partialimageb64", "encryptedcontent", "pem", "pfx":
		return hidden
	}
	if k.contains("authorization") || k.contains("cookie") ||
		k.contains("secret") || k.contains("password") ||
		k.contains("credential") || k.contains("privatekey") ||
		k.contains("apikey") || k.contains("accesskey") ||
		k.contains("promptcachekey") || k.hasSuffix("sessionid") ||
		k.hasSuffix("key") || k.hasSuffix("keys") ||
		k.contains("signature") || k.contains("base64") ||
		k.hasSuffix("audiobuffer") || k.hasSuffix("b64") ||
		k.hasSuffix("passwd") || k.hasSuffix("passphrase") {
		return hidden
	}
	if k.hasSuffix("headers") {
		return headers
	}
	if k.contains("token") {
		// Preserve usage counters and generation limits. Credential containers
		// and token aliases (including token_value and token[0]) stay hidden.
		switch string(k) {
		case "tokenizer", "tokencount", "tokenlimit", "tokenspersecond", "tokensused", "tokensremaining":
			return ordinary
		}
		if k.hasSuffix("tokencount") || k.hasSuffix("tokensdetails") ||
			k.hasSuffix("tokens") && (k.hasPrefix("max") || k.hasPrefix("min") ||
				k.hasPrefix("cache") || k.hasPrefix("input") || k.hasPrefix("output") ||
				k.hasPrefix("prompt") || k.hasPrefix("completion") || k.hasPrefix("total") ||
				k.hasPrefix("reasoning") || k.hasPrefix("audio") || k.hasSuffix("predictiontokens")) {
			return ordinary
		}
		return hidden
	}
	return ordinary
}

// Validate with the standard library before walking token boundaries. Working
// memory depends on open objects and edits, not the size of skipped strings.
func (p *preview) json(embedded int) string {
	if len(p.src) > maxJSONBytes {
		return "too_large"
	}
	if embedded > maxEmbedded {
		return "too_deep"
	}
	// json.Valid grows its own parse stack before our walk sees the input.
	// Bound that stack first and allow for its growth through 64 levels.
	// Validation finishes before any nested validation can start.
	if !p.scannerReady {
		if !p.take(2048) {
			return workspaceLimit
		}
		p.scannerReady = true
	}
	if p.left != unbounded && !withinJSONDepth(p.src) {
		return "too_deep"
	}
	if !utf8.Valid(p.src) {
		return "invalid_json"
	}
	// Invalid embedded documents can occur repeatedly in one message.
	// Reserve room for the scanner's syntax error and its short diagnostic.
	const syntaxErrorBytes = 256
	if !p.take(syntaxErrorBytes) {
		return workspaceLimit
	}
	if !json.Valid(p.src) {
		return "invalid_json"
	}
	if p.left != unbounded {
		p.left += syntaxErrorBytes // No error was constructed.
	}
	j := jsonWalk{preview: p, embedded: embedded}
	j.space()
	return j.value(0, ordinary)
}

// Most messages have few opening delimiters. For the rest, skip quoted
// content without assuming the input is valid yet.
func withinJSONDepth(src []byte) bool {
	if len(src) <= maxDepth || bytes.Count(src, []byte("{"))+bytes.Count(src, []byte("[")) <= maxDepth {
		return true
	}
	depth := 0
	for i := 0; i < len(src); i++ {
		switch src[i] {
		case '"':
			for i++; i < len(src) && src[i] != '"'; i++ {
				if src[i] == '\\' {
					i++
				}
			}
		case '{', '[':
			depth++
			if depth > maxDepth {
				return false
			}
		case '}', ']':
			depth--
		}
	}
	return true
}

type jsonWalk struct {
	*preview
	pos, values, embedded, openKeys int
	heads                           [256]uint16
	small                           [8]keyEntry
}

// Bucket chains use one-based indices into the stack of open keys. A child
// object shadows its parent and pops its entries on close. This keeps the
// duplicate check independent of opaque map growth and reuses sibling space.
type keyEntry struct {
	hash uint64
	prev uint16
}

func (j *jsonWalk) keys() []keyEntry {
	if buf := j.keyBuf[j.embedded]; buf != nil {
		return buf
	}
	return j.small[:]
}

func (j *jsonWalk) addKey(key []byte, first int) string {
	keys := j.keys()
	hash := maphash.Bytes(keySeed, key)
	head := &j.heads[byte(hash)]
	for i := *head; int(i) > first; i = keys[i-1].prev {
		if keys[i-1].hash == hash {
			return "duplicate_key"
		}
	}
	if j.openKeys == len(keys) {
		buf := larger(j.workspace, keys, len(keys)+1, maxFields)
		if buf == nil {
			return workspaceLimit
		}
		j.keyBuf[j.embedded] = buf[:cap(buf)]
		keys = j.keyBuf[j.embedded]
	}
	keys[j.openKeys] = keyEntry{hash, *head}
	j.openKeys++
	*head = uint16(j.openKeys)
	return ""
}

func (j *jsonWalk) popKeys(first int) {
	keys := j.keys()
	for i := j.openKeys - 1; i >= first; i-- {
		entry := keys[i]
		j.heads[byte(entry.hash)] = entry.prev
	}
	j.openKeys = first
}

func (j *jsonWalk) space() {
	for j.pos < len(j.src) && j.src[j.pos] <= ' ' {
		j.pos++
	}
}

// Only called on validated JSON. A backslash always escapes at least one byte.
func (j *jsonWalk) quoted() (raw []byte, escaped bool) {
	start := j.pos
	j.pos++
	for j.src[j.pos] != '"' {
		if j.src[j.pos] == '\\' {
			escaped = true
			j.pos++
		}
		j.pos++
	}
	j.pos++
	return j.src[start:j.pos], escaped
}

func (j *jsonWalk) value(depth int, kind field) string {
	j.values++
	if j.values > maxValues || j.full || j.left < 0 {
		return "limit"
	}
	start := j.pos
	first := j.src[start]
	if kind == headers && first != '{' {
		kind = hidden
	}
	if kind == hidden && (first == '{' || first == '[') {
		// Consume a sensitive subtree without decoding or editing its children.
		level := 0
		for {
			switch j.src[j.pos] {
			case '"':
				j.quoted()
				continue
			case '[', '{':
				level++
				if depth+level > maxDepth {
					return "too_deep"
				}
			case ']', '}':
				level--
			}
			j.pos++
			if level == 0 {
				j.replace(start, j.pos, quotedMask)
				return ""
			}
		}
	}
	switch first {
	case '{', '[':
		if depth >= maxDepth {
			return "too_deep"
		}
		return j.container(depth+1, first == '{', kind)
	case '"':
		raw, escaped := j.quoted()
		if kind != hidden {
			return j.stringValue(start, raw, escaped, kind)
		}
	default:
		for j.pos < len(j.src) && j.src[j.pos] > ' ' && j.src[j.pos] != ',' && j.src[j.pos] != ']' && j.src[j.pos] != '}' {
			j.pos++
		}
		if j.pos-start >= maxScalarBytes {
			kind = hidden
		}
	}
	if kind == hidden {
		j.replace(start, j.pos, quotedMask)
	}
	return ""
}

func (j *jsonWalk) stringValue(start int, raw []byte, escaped bool, kind field) string {
	content := raw[1 : len(raw)-1]
	// Avoid materializing large escaped blobs just to redact them.
	if len(content) >= maxScalarBytes || (escaped && len(content) > 128 && !looksJSON(bytes.TrimSpace(content)) && longRun(content, true) >= 0) {
		j.replace(start, j.pos, quotedMask)
		return ""
	}
	b := j.decode(raw, escaped)
	if b == nil {
		return "invalid_json"
	}
	if kind == eventType && mediaEvent(b) {
		return "media"
	}
	if kind == encodedJSON && !completeArgument(b) {
		j.replace(start, j.pos, quotedMask)
		return ""
	}
	clean := j.scrub(b, j.embedded)
	if clean == nil {
		return ""
	}
	if bytes.Equal(clean, mask) {
		j.replace(start, j.pos, quotedMask)
		return ""
	}
	quoted := j.quote(clean)
	if quoted == nil {
		return workspaceLimit
	}
	j.replace(start, j.pos, quoted)
	return ""
}

// A tool argument can straddle independent messages. Only an entire object
// or array can be checked in isolation. The normal embedded walk validates it.
func completeArgument(b []byte) bool {
	b = bytes.TrimSpace(b)
	return len(b) == 0 || b[0] == '{' || b[0] == '[' && !bracketLabel(b)
}

func isToolDelta(b []byte) bool {
	return string(bytes.TrimSpace(b)) == "response.function_call_arguments.delta"
}

// The field that identifies a sensitive value can follow it. Keep the span
// and edit indices only, so neither order requires copying or reparsing it.
type memberSpan struct {
	start, end, first, last int
	isDelta                 bool
}

func (m memberSpan) hide(p *preview) {
	if p.full {
		return
	}
	for _, e := range p.edits[m.first:m.last] {
		p.delta -= len(e.value) - (e.end - e.start)
	}
	if m.first == m.last && !p.roomForEdits(1) {
		return
	}
	old := p.edits
	p.edits = p.edits[:len(old)+1-(m.last-m.first)]
	copy(p.edits[m.first+1:], old[m.last:])
	if len(p.edits) < len(old) {
		clear(old[len(p.edits):])
	}
	p.edits[m.first] = edit{m.start, m.end, quotedValue}
	p.delta += len(quotedMask) - (m.end - m.start)
	if p.delta > maxJSONBytes {
		p.full = true
	}
}

func (j *jsonWalk) memberLabel(raw []byte) []byte {
	if len(raw) < 2 || raw[0] != '"' || len(raw) > maxKeyBytes+2 {
		return nil
	}
	return j.decode(raw, bytes.IndexByte(raw, '\\') >= 0)
}

func (j *jsonWalk) container(depth int, object bool, kind field) string {
	start, edits, delta := j.pos, len(j.edits), j.delta
	var media, sensitiveName bool
	toolDelta := depth == 1 && j.toolDelta
	var spans [3]memberSpan
	pending := spans[:0]
	j.pos++
	j.space()
	// Only fingerprints of keys in currently open objects are retained. A hash
	// collision conservatively omits the message, just like a duplicate key.
	firstKey := j.openKeys
	for j.src[j.pos] != '}' && j.src[j.pos] != ']' {
		child := ordinary
		var labelKey string
		if object {
			raw, escaped := j.quoted()
			if len(raw)-2 > maxKeyBytes || j.openKeys >= maxFields {
				return "limit"
			}
			key := j.decode(raw, escaped)
			if key == nil {
				return "invalid_json"
			}
			if reason := j.addKey(key, firstKey); reason != "" {
				return reason
			}
			if unsafeName(key) {
				return "unsafe_key"
			}
			child = classify(key)
			if kind == headers || len(key) >= 3 && len(key) <= 6 {
				var buf [256]byte
				lower := lowerToken(buf[:0], key)
				if kind == headers {
					if !j.take(int64(len(lower))) {
						return workspaceLimit
					}
					if !allowedHeader(string(lower)) {
						child = hidden
					}
				}
				// A child value can reuse the key's decoding buffer.
				if len(key) >= 3 && len(key) <= 6 {
					labelKey = string(lower)
				}
			}
			j.space()
			j.pos++ // colon
			j.space()
		}
		memberStart, first := j.pos, len(j.edits)
		if reason := j.value(depth, child); reason != "" {
			if reason != "media" || depth == 1 {
				return reason
			}
			// A type discriminator may follow the payload. Hide the whole
			// nested media object and preserve the surrounding message.
			media = true
		}
		if labelKey != "" {
			raw := j.src[memberStart:j.pos]
			switch labelKey {
			case "key", "name":
				b := j.memberLabel(raw)
				label := classify(b)
				sensitiveName = sensitiveName || b == nil || label == hidden || label == headers
			case "type", "event":
				toolDelta = toolDelta || isToolDelta(j.memberLabel(raw))
			case "value", "values", "delta":
				isDelta := labelKey == "delta"
				if !isDelta || raw[0] == '"' && !completeArgument(raw[1:len(raw)-1]) {
					var ok bool
					pending, ok = grow(j.workspace, pending, len(pending)+1, maxFields)
					if !ok {
						return workspaceLimit
					}
					pending = append(pending, memberSpan{memberStart, j.pos, first, len(j.edits), isDelta})
				}
			}
		}
		j.space()
		if j.src[j.pos] == ',' {
			j.pos++
			j.space()
		}
	}
	j.popKeys(firstKey)
	j.pos++
	if media {
		p := j.preview
		p.edits = p.edits[:edits]
		j.delta = delta
		j.replace(start, j.pos, quotedMask)
	} else if sensitiveName || toolDelta {
		// Replace later spans first to preserve earlier edit indices.
		for _, m := range slices.Backward(pending) {
			if m.isDelta && toolDelta || !m.isDelta && sensitiveName {
				m.hide(j.preview)
			}
		}
	}
	return ""
}

func mediaEvent(b []byte) bool {
	if len(b) > maxKeyBytes {
		return true
	}
	var buf [2 * maxKeyBytes]byte
	t := lowerToken(buf[:0], bytes.TrimSpace(b))
	switch string(t) {
	case "audio", "input_audio", "output_audio", "video", "input_video", "output_video", "base64", "audio_delta", "video_delta":
		return true
	}
	return t.hasPrefix("audio/") || t.hasPrefix("video/") ||
		t.hasPrefix("image/") || t.contains("audio.delta") ||
		t.contains("audio_buffer.append") || t.contains("video.delta") ||
		bytes.Contains(t, []byte("image_generation_call.partial_image"))
}
