package chatgptweb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func normalizeConversationTurnstileEnvironment(environment ConversationTurnstileEnvironment, startedAt time.Time) (map[string]any, []string, []string) {
	persona := browserprofile.CanonicalPersona(environment.Persona)
	profile := resolveSentinelBrowserProfile(environment)
	location := strings.TrimSpace(environment.Location)
	if location == "" {
		location = "https://chatgpt.com/"
	}
	locationOrigin, locationPath, locationSearch := conversationTurnstileLocationParts(location)
	locationRef := &conversationTurnstileLocationRef{
		href:     location,
		origin:   locationOrigin,
		pathname: locationPath,
		search:   locationSearch,
	}
	sources := append([]string(nil), environment.ScriptSources...)
	if len(sources) == 0 {
		sources = []string{defaultConversationPoWScript}
	}
	storageKeys := append([]string(nil), environment.LocalStorageKeys...)
	if len(storageKeys) == 0 {
		storageKeys = append([]string(nil), conversationTurnstileLocalStorageKeys...)
	}
	navigatorLanguage, navigatorLanguages := environment.browserLanguage()
	languageValues := make([]any, len(navigatorLanguages))
	for index := range navigatorLanguages {
		languageValues[index] = navigatorLanguages[index]
	}
	languages := conversationTurnstileArrayValue(languageValues)
	values := map[string]any{
		"window.navigator.userAgent":                 persona.UserAgent,
		"window.navigator.language":                  navigatorLanguage,
		"window.navigator.languages":                 languages,
		"window.navigator.hardwareConcurrency":       profile.hardwareConcurrency,
		"window.navigator.platform":                  persona.Platform,
		"window.navigator.vendor":                    "Google Inc.",
		"window.navigator.webdriver":                 false,
		"window.navigator.cookieEnabled":             true,
		"window.navigator.onLine":                    true,
		"window.navigator.deviceMemory":              profile.deviceMemory,
		"window.navigator.maxTouchPoints":            profile.maxTouchPoints,
		"window.navigator.pdfViewerEnabled":          true,
		"window.navigator.product":                   "Gecko",
		"window.screen.width":                        profile.screenWidth,
		"window.screen.height":                       profile.screenHeight,
		"window.screen.availLeft":                    profile.availLeft,
		"window.screen.availTop":                     profile.availTop,
		"window.screen.availWidth":                   profile.availWidth,
		"window.screen.availHeight":                  profile.availHeight,
		"window.screen.colorDepth":                   profile.colorDepth,
		"window.screen.pixelDepth":                   profile.colorDepth,
		"window.innerWidth":                          profile.innerWidth,
		"window.innerHeight":                         profile.innerHeight,
		"window.outerWidth":                          profile.outerWidth,
		"window.outerHeight":                         profile.outerHeight,
		"window.devicePixelRatio":                    profile.devicePixelRatio,
		"window.location":                            locationRef,
		"window.location.href":                       location,
		"window.location.origin":                     locationOrigin,
		"window.location.pathname":                   locationPath,
		"window.location.search":                     locationSearch,
		"window.document.URL":                        location,
		"window.document.location":                   locationRef,
		"window.document.referrer":                   "https://auth.openai.com/",
		"window.document.readyState":                 "complete",
		"window.document.hidden":                     false,
		"window.document.visibilityState":            "visible",
		"window.__reactRouterContext.basename":       "/",
		"window.__reactRouterContext.future":         map[string]any{},
		"window.__reactRouterContext.isSpaMode":      true,
		"window.__reactRouterContext.routeDiscovery": map[string]any{},
		"window.__reactRouterContext.ssr":            false,
		"window.__reactRouterContext.state":          conversationTurnstileUndefined,
		"window.__oai_so_uk":                         0,
		"window.__oai_so_uin":                        0,
		"window.__oai_so_ui":                         0,
		// The collector tests this callback before installing its own bound function.
		"window.__oai_so_hpm":                       conversationTurnstileUndefined,
		"window.history.length":                     1,
		"window.localStorage.length":                len(storageKeys),
		"window.performance.timeOrigin":             float64(startedAt.UnixNano()) / float64(time.Millisecond),
		"window.performance.memory.jsHeapSizeLimit": profile.jsHeapSizeLimit,
	}
	return values, sources, storageKeys
}

func conversationTurnstileLocationParts(location string) (string, string, string) {
	parsed, err := url.Parse(strings.TrimSpace(location))
	if err != nil || parsed == nil || parsed.Scheme == "" || parsed.Host == "" {
		return strings.TrimSuffix(location, "/"), "/", ""
	}
	pathname := parsed.EscapedPath()
	if pathname == "" {
		pathname = "/"
	}
	origin := parsed.Scheme + "://" + parsed.Host
	search := ""
	if parsed.RawQuery != "" {
		search = "?" + parsed.RawQuery
	}
	return origin, pathname, search
}

func decodeConversationTurnstileDX(value string) ([]byte, error) {
	return decodeConversationTurnstileDXContext(context.Background(), value)
}

func decodeConversationTurnstileDXContext(ctx context.Context, value string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if base64.StdEncoding.DecodedLen(len(value)) > conversationTurnstileMaxBytes {
		return nil, fmt.Errorf("decode conversation turnstile challenge: payload exceeds %d bytes", conversationTurnstileMaxBytes)
	}
	decoded, err := decodeConversationTurnstileBase64(ctx, base64.StdEncoding, value)
	if err == nil {
		if len(decoded) > conversationTurnstileMaxBytes {
			return nil, fmt.Errorf("decode conversation turnstile challenge: payload exceeds %d bytes", conversationTurnstileMaxBytes)
		}
		return decoded, nil
	}
	decoded, rawErr := decodeConversationTurnstileBase64(ctx, base64.RawStdEncoding, value)
	if rawErr != nil {
		return nil, fmt.Errorf("decode conversation turnstile challenge: %w", err)
	}
	if len(decoded) > conversationTurnstileMaxBytes {
		return nil, fmt.Errorf("decode conversation turnstile challenge: payload exceeds %d bytes", conversationTurnstileMaxBytes)
	}
	return decoded, nil
}

func decodeConversationTurnstileBase64(ctx context.Context, encoding *base64.Encoding, value string) ([]byte, error) {
	const chunkSize = 16 << 10
	decoded := make([]byte, encoding.DecodedLen(len(value)))
	written := 0
	for offset := 0; offset < len(value); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(offset+chunkSize, len(value))
		count, err := encoding.Decode(decoded[written:], []byte(value[offset:end]))
		written += count
		if err != nil {
			return nil, err
		}
		offset = end
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return decoded[:written], nil
}

func xorConversationTurnstileBytes(value, key []byte) []byte {
	out, _ := xorConversationTurnstileBytesContext(context.Background(), value, key)
	return out
}

func xorConversationTurnstileBytesContext(ctx context.Context, value, key []byte) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	out := make([]byte, len(value))
	for index := range value {
		if index%(16<<10) == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		out[index] = value[index]
		if len(key) > 0 {
			out[index] ^= key[index%len(key)]
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func decodeConversationTurnstileJSON(payload []byte) (any, error) {
	return decodeConversationTurnstileJSONWithBudget(payload, &conversationTurnstileMemoryBudget{})
}

type conversationTurnstileJSONDecodeState struct {
	ctx          context.Context
	memoryBudget *conversationTurnstileMemoryBudget
	payload      []byte
	offset       int
	nodes        int
	checkedAt    int
	checkedNodes int
}

func decodeConversationTurnstileJSONWithBudget(payload []byte, memoryBudget *conversationTurnstileMemoryBudget) (any, error) {
	return decodeConversationTurnstileJSONWithContextAndBudget(context.Background(), payload, memoryBudget)
}

func decodeConversationTurnstileJSONWithContextAndBudget(ctx context.Context, payload []byte, memoryBudget *conversationTurnstileMemoryBudget) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if memoryBudget == nil {
		memoryBudget = &conversationTurnstileMemoryBudget{}
	}
	state := &conversationTurnstileJSONDecodeState{ctx: ctx, memoryBudget: memoryBudget, payload: payload}
	value, err := state.parseValue(0)
	if err != nil {
		return nil, err
	}
	if err = state.skipWhitespace(); err != nil {
		return nil, err
	}
	if state.offset != len(state.payload) {
		return nil, fmt.Errorf("multiple JSON values at byte %d", state.offset)
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return value, nil
}

func (state *conversationTurnstileJSONDecodeState) parseValue(depth int) (any, error) {
	if depth > conversationTurnstileMaxJSONDepth {
		return nil, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile JSON exceeds depth %d", conversationTurnstileMaxJSONDepth)}
	}
	state.nodes++
	if state.nodes > conversationTurnstileMaxJSONNodes {
		return nil, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile JSON exceeds %d nodes", conversationTurnstileMaxJSONNodes)}
	}
	if err := state.checkContextAt(state.offset, false); err != nil {
		return nil, err
	}
	if err := state.skipWhitespace(); err != nil {
		return nil, err
	}
	if state.offset >= len(state.payload) {
		return nil, io.ErrUnexpectedEOF
	}
	switch state.payload[state.offset] {
	case '[':
		return state.parseArray(depth)
	case '{':
		return state.parseObject(depth)
	case '"':
		return state.parseString()
	default:
		return state.parseScalar()
	}
}

func (state *conversationTurnstileJSONDecodeState) parseArray(depth int) (any, error) {
	if err := state.memoryBudget.reserve(24); err != nil {
		return nil, err
	}
	state.offset++
	array := &conversationTurnstileArray{items: make([]any, 0, 1)}
	if err := state.skipWhitespace(); err != nil {
		return nil, err
	}
	if state.consumeByte(']') {
		return array, nil
	}
	for {
		item, err := state.parseValue(depth + 1)
		if err != nil {
			return nil, err
		}
		if err = state.memoryBudget.reserve(16); err != nil {
			return nil, err
		}
		array.items = append(array.items, item)
		if err = state.skipWhitespace(); err != nil {
			return nil, err
		}
		if state.consumeByte(']') {
			return array, nil
		}
		if !state.consumeByte(',') {
			return nil, state.syntaxError("expected ',' or ']'")
		}
	}
}

func (state *conversationTurnstileJSONDecodeState) parseObject(depth int) (any, error) {
	if err := state.memoryBudget.reserve(128); err != nil {
		return nil, err
	}
	state.offset++
	object := newConversationTurnstileOrderedMap()
	if err := state.skipWhitespace(); err != nil {
		return nil, err
	}
	if state.consumeByte('}') {
		return object, nil
	}
	for {
		if err := state.skipWhitespace(); err != nil {
			return nil, err
		}
		if state.offset >= len(state.payload) || state.payload[state.offset] != '"' {
			return nil, state.syntaxError("expected object key")
		}
		key, err := state.parseString()
		if err != nil {
			return nil, err
		}
		if err = state.memoryBudget.reserve(48); err != nil {
			return nil, err
		}
		if err = state.skipWhitespace(); err != nil {
			return nil, err
		}
		if !state.consumeByte(':') {
			return nil, state.syntaxError("expected ':'")
		}
		value, err := state.parseValue(depth + 1)
		if err != nil {
			return nil, err
		}
		object.set(key, value)
		if err = state.skipWhitespace(); err != nil {
			return nil, err
		}
		if state.consumeByte('}') {
			return object, nil
		}
		if !state.consumeByte(',') {
			return nil, state.syntaxError("expected ',' or '}'")
		}
	}
}

func (state *conversationTurnstileJSONDecodeState) parseString() (any, error) {
	end, err := state.scanString(state.offset)
	if err != nil {
		return nil, err
	}
	rawSize := end - state.offset
	if err = state.memoryBudget.reserve(16); err != nil {
		return nil, err
	}
	if err = state.memoryBudget.reserve(rawSize * 2); err != nil {
		return nil, err
	}
	if rawSize >= 4<<10 {
		if err = state.checkContextAt(state.offset, true); err != nil {
			return nil, err
		}
	}
	units := make([]uint16, 0, rawSize)
	for index := state.offset + 1; index < end-1; {
		if err = state.checkContextAt(index, false); err != nil {
			return nil, err
		}
		character := state.payload[index]
		if character == '\\' {
			index++
			escaped := state.payload[index]
			index++
			switch escaped {
			case '"', '\\', '/':
				units = append(units, uint16(escaped))
			case 'b':
				units = append(units, '\b')
			case 'f':
				units = append(units, '\f')
			case 'n':
				units = append(units, '\n')
			case 'r':
				units = append(units, '\r')
			case 't':
				units = append(units, '\t')
			case 'u':
				unit, ok := parseConversationTurnstileHexUnit(state.payload[index : index+4])
				if !ok {
					return nil, state.syntaxError("invalid unicode escape")
				}
				units = append(units, unit)
				index += 4
			}
			continue
		}
		runeValue, width := utf8.DecodeRune(state.payload[index : end-1])
		if runeValue == utf8.RuneError && width == 1 {
			return nil, state.syntaxError("invalid UTF-8 in string")
		}
		if runeValue <= 0xffff {
			units = append(units, uint16(runeValue))
		} else {
			high, low := utf16.EncodeRune(runeValue)
			units = append(units, uint16(high), uint16(low))
		}
		index += width
	}
	state.offset = end
	if conversationTurnstileHasIsolatedSurrogate(units) {
		return conversationTurnstileJSString{units: units}, nil
	}
	return string(utf16.Decode(units)), nil
}

func (state *conversationTurnstileJSONDecodeState) parseScalar() (any, error) {
	start := state.offset
	for state.offset < len(state.payload) {
		if err := state.checkContextAt(state.offset, false); err != nil {
			return nil, err
		}
		switch state.payload[state.offset] {
		case ' ', '\t', '\r', '\n', ',', ']', '}':
			goto parsed
		default:
			state.offset++
		}
	}
parsed:
	if state.offset == start {
		return nil, state.syntaxError("expected JSON value")
	}
	raw := state.payload[start:state.offset]
	if err := state.memoryBudget.reserve(16 + len(raw)); err != nil {
		return nil, err
	}
	switch string(raw) {
	case "null":
		return nil, nil
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	if !json.Valid(raw) {
		return nil, state.syntaxError("invalid JSON scalar")
	}
	parsed, _ := strconv.ParseFloat(string(raw), 64)
	return parsed, nil
}

func (state *conversationTurnstileJSONDecodeState) skipWhitespace() error {
	for state.offset < len(state.payload) {
		if err := state.checkContextAt(state.offset, false); err != nil {
			return err
		}
		switch state.payload[state.offset] {
		case ' ', '\t', '\r', '\n':
			state.offset++
		default:
			return nil
		}
	}
	return nil
}

func (state *conversationTurnstileJSONDecodeState) checkContextAt(offset int, force bool) error {
	if state.ctx == nil {
		return nil
	}
	if !force && offset-state.checkedAt < 4<<10 && state.nodes-state.checkedNodes < 256 {
		return nil
	}
	state.checkedAt = offset
	state.checkedNodes = state.nodes
	return state.ctx.Err()
}

func (state *conversationTurnstileJSONDecodeState) consumeByte(expected byte) bool {
	if state.offset >= len(state.payload) || state.payload[state.offset] != expected {
		return false
	}
	state.offset++
	return true
}

func (state *conversationTurnstileJSONDecodeState) syntaxError(message string) error {
	return fmt.Errorf("%s at byte %d", message, state.offset)
}

func (state *conversationTurnstileJSONDecodeState) scanString(start int) (int, error) {
	if start >= len(state.payload) || state.payload[start] != '"' {
		return 0, fmt.Errorf("expected JSON string at byte %d", start)
	}
	for index := start + 1; index < len(state.payload); {
		if err := state.checkContextAt(index, false); err != nil {
			return 0, err
		}
		switch state.payload[index] {
		case '"':
			return index + 1, nil
		case '\\':
			index++
			if index >= len(state.payload) {
				return 0, io.ErrUnexpectedEOF
			}
			switch state.payload[index] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				index++
			case 'u':
				if index+4 >= len(state.payload) {
					return 0, io.ErrUnexpectedEOF
				}
				if _, ok := parseConversationTurnstileHexUnit(state.payload[index+1 : index+5]); !ok {
					return 0, fmt.Errorf("invalid unicode escape at byte %d", index)
				}
				index += 5
			default:
				return 0, fmt.Errorf("invalid escape at byte %d", index)
			}
		default:
			if state.payload[index] < 0x20 {
				return 0, fmt.Errorf("invalid control character at byte %d", index)
			}
			_, width := utf8.DecodeRune(state.payload[index:])
			if width == 1 && state.payload[index] >= utf8.RuneSelf {
				return 0, fmt.Errorf("invalid UTF-8 at byte %d", index)
			}
			index += width
		}
	}
	return 0, io.ErrUnexpectedEOF
}

func parseConversationTurnstileHexUnit(value []byte) (uint16, bool) {
	if len(value) != 4 {
		return 0, false
	}
	var unit uint16
	for _, character := range value {
		unit <<= 4
		switch {
		case character >= '0' && character <= '9':
			unit |= uint16(character - '0')
		case character >= 'a' && character <= 'f':
			unit |= uint16(character-'a') + 10
		case character >= 'A' && character <= 'F':
			unit |= uint16(character-'A') + 10
		default:
			return 0, false
		}
	}
	return unit, true
}

func conversationTurnstileHasIsolatedSurrogate(units []uint16) bool {
	for index := 0; index < len(units); index++ {
		unit := units[index]
		if unit >= 0xd800 && unit <= 0xdbff {
			if index+1 < len(units) && units[index+1] >= 0xdc00 && units[index+1] <= 0xdfff {
				index++
				continue
			}
			return true
		}
		if unit >= 0xdc00 && unit <= 0xdfff {
			return true
		}
	}
	return false
}
