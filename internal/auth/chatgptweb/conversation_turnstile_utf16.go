package chatgptweb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

func conversationTurnstileUTF16CodeUnitAt(value any, index int) (uint16, bool) {
	if index < 0 {
		return 0, false
	}
	if typed, ok := value.(conversationTurnstileJSString); ok {
		if index >= len(typed.units) {
			return 0, false
		}
		return typed.units[index], true
	}
	text, ok := value.(string)
	if !ok {
		return 0, false
	}
	position := 0
	for offset := 0; offset < len(text); {
		first, second, count, width := conversationTurnstileNextUTF16(text, offset)
		if position == index {
			return first, true
		}
		if count == 2 && position+1 == index {
			return second, true
		}
		position += count
		offset += width
	}
	return 0, false
}

func conversationTurnstileNextUTF16(value string, offset int) (uint16, uint16, int, int) {
	if offset+2 < len(value) && value[offset] == 0xed && value[offset+1]&0xc0 == 0x80 && value[offset+2]&0xc0 == 0x80 {
		codePoint := rune(value[offset]&0x0f)<<12 | rune(value[offset+1]&0x3f)<<6 | rune(value[offset+2]&0x3f)
		if codePoint >= 0xd800 && codePoint <= 0xdfff {
			return uint16(codePoint), 0, 1, 3
		}
	}
	runeValue, width := utf8.DecodeRuneInString(value[offset:])
	if runeValue <= 0xffff {
		return uint16(runeValue), 0, 1, width
	}
	high, low := utf16.EncodeRune(runeValue)
	return uint16(high), uint16(low), 2, width
}

func conversationTurnstileStringFromUTF16(units []uint16) string {
	encoded := make([]byte, 0, len(units)*3)
	for index := 0; index < len(units); index++ {
		unit := units[index]
		if unit >= 0xd800 && unit <= 0xdbff && index+1 < len(units) && units[index+1] >= 0xdc00 && units[index+1] <= 0xdfff {
			encoded = utf8.AppendRune(encoded, utf16.DecodeRune(rune(unit), rune(units[index+1])))
			index++
			continue
		}
		if unit >= 0xd800 && unit <= 0xdfff {
			encoded = append(encoded,
				byte(0xe0|unit>>12),
				byte(0x80|(unit>>6)&0x3f),
				byte(0x80|unit&0x3f),
			)
			continue
		}
		encoded = utf8.AppendRune(encoded, rune(unit))
	}
	return string(encoded)
}

func conversationTurnstileUTF16Index(value, search string) int {
	byteIndex := strings.Index(value, search)
	if byteIndex < 0 {
		return -1
	}
	return conversationTurnstileUTF16Length(value[:byteIndex])
}

func conversationTurnstileUTF16UnitsIndex(valueUnits, searchUnits []uint16) int {
	if len(searchUnits) == 0 {
		return 0
	}
	if len(searchUnits) > len(valueUnits) {
		return -1
	}
	prefix := make([]int, len(searchUnits))
	for index, matched := 1, 0; index < len(searchUnits); index++ {
		for matched > 0 && searchUnits[index] != searchUnits[matched] {
			matched = prefix[matched-1]
		}
		if searchUnits[index] == searchUnits[matched] {
			matched++
		}
		prefix[index] = matched
	}
	for index, matched := 0, 0; index < len(valueUnits); index++ {
		for matched > 0 && valueUnits[index] != searchUnits[matched] {
			matched = prefix[matched-1]
		}
		if valueUnits[index] == searchUnits[matched] {
			matched++
		}
		if matched == len(searchUnits) {
			return index - len(searchUnits) + 1
		}
	}
	return -1
}

type conversationTurnstileJSONVisit struct {
	kind byte
	ptr  uintptr
}

func marshalConversationTurnstileJSON(value any) ([]byte, error) {
	return marshalConversationTurnstileJSONLimited(value, conversationTurnstileMaxValueBytes)
}

type conversationTurnstileLimitedBuffer struct {
	bytes.Buffer
	ctx     context.Context
	max     int
	charge  func(int) error
	reserve func(int) error
	err     error
}

func (buffer *conversationTurnstileLimitedBuffer) prepareWrite(size int) error {
	if buffer.err != nil {
		return buffer.err
	}
	if buffer.ctx != nil {
		if err := buffer.ctx.Err(); err != nil {
			buffer.err = err
			return err
		}
	}
	if buffer.charge != nil {
		if err := buffer.charge(size); err != nil {
			buffer.err = err
			return err
		}
	}
	if size < 0 || size > buffer.max-buffer.Len() {
		buffer.err = conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile JSON exceeds %d bytes", buffer.max)}
		return buffer.err
	}
	if buffer.reserve != nil {
		if err := buffer.reserve(size); err != nil {
			buffer.err = err
			return err
		}
	}
	return nil
}

func (buffer *conversationTurnstileLimitedBuffer) Write(payload []byte) (int, error) {
	if err := buffer.prepareWrite(len(payload)); err != nil {
		return 0, err
	}
	return buffer.Buffer.Write(payload)
}

func (buffer *conversationTurnstileLimitedBuffer) WriteString(value string) (int, error) {
	if err := buffer.prepareWrite(len(value)); err != nil {
		return 0, err
	}
	return buffer.Buffer.WriteString(value)
}

func (buffer *conversationTurnstileLimitedBuffer) WriteByte(value byte) error {
	if err := buffer.prepareWrite(1); err != nil {
		return err
	}
	return buffer.Buffer.WriteByte(value)
}

func (buffer *conversationTurnstileLimitedBuffer) WriteUTF16(units []uint16) (int, error) {
	size := conversationTurnstileUTF16UTF8Length(units)
	if err := buffer.prepareWrite(size); err != nil {
		return 0, err
	}
	return buffer.Buffer.WriteString(conversationTurnstileStringFromUTF16(units))
}

func conversationTurnstileUTF16UTF8Length(units []uint16) int {
	length := 0
	for index := 0; index < len(units); index++ {
		unit := units[index]
		switch {
		case unit < 0x80:
			length++
		case unit < 0x800:
			length += 2
		case unit >= 0xd800 && unit <= 0xdbff && index+1 < len(units) && units[index+1] >= 0xdc00 && units[index+1] <= 0xdfff:
			length += 4
			index++
		default:
			length += 3
		}
	}
	return length
}

func marshalConversationTurnstileJSONLimited(value any, maxBytes int) ([]byte, error) {
	return marshalConversationTurnstileJSONLimitedContext(nil, value, maxBytes, nil, nil)
}

func marshalConversationTurnstileJSONLimitedContext(ctx context.Context, value any, maxBytes int, charge, reserve func(int) error) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, conversationTurnstileFatalError{message: "conversation turnstile JSON limit is invalid"}
	}
	buffer := &conversationTurnstileLimitedBuffer{ctx: ctx, max: maxBytes, charge: charge, reserve: reserve}
	nodes := 0
	if err := writeConversationTurnstileJSON(buffer, value, make(map[conversationTurnstileJSONVisit]bool), 0, &nodes); err != nil {
		return nil, err
	}
	if buffer.err != nil {
		return nil, buffer.err
	}
	return buffer.Bytes(), nil
}

func writeConversationJSONArray(buffer *conversationTurnstileLimitedBuffer, items []any, seen map[conversationTurnstileJSONVisit]bool, depth int, nodes *int) error {
	buffer.WriteByte('[')
	for index, item := range items {
		if index > 0 {
			buffer.WriteByte(',')
		}
		if conversationTurnstileJSONUnsupported(item) {
			buffer.WriteString("null")
			continue
		}
		if err := writeConversationTurnstileJSON(buffer, item, seen, depth+1, nodes); err != nil {
			return err
		}
	}
	buffer.WriteByte(']')
	return nil
}

func writeConversationOrderedObject(buffer *conversationTurnstileLimitedBuffer, typed *conversationTurnstileOrderedMap, seen map[conversationTurnstileJSONVisit]bool, depth int, nodes *int) error {
	if typed == nil {
		buffer.WriteString("null")
		return nil
	}
	visit := conversationTurnstileJSONVisit{kind: 'o', ptr: reflect.ValueOf(typed).Pointer()}
	if seen[visit] {
		return fmt.Errorf("conversation turnstile JSON contains a cycle")
	}
	seen[visit] = true
	defer delete(seen, visit)
	buffer.WriteByte('{')
	written := 0
	keys, err := typed.jsKeys(buffer.ctx, buffer.reserve, buffer.charge)
	if err != nil {
		return err
	}
	for _, key := range keys {
		item := typed.values[conversationTurnstileMapKey(key)]
		if conversationTurnstileJSONUnsupported(item) {
			continue
		}
		if written > 0 {
			buffer.WriteByte(',')
		}
		if stringKey, ok := key.(conversationTurnstileJSString); ok {
			if err := writeConversationTurnstileJSONStringUnits(buffer, stringKey.units); err != nil {
				return err
			}
		} else {
			units, errUnits := conversationTurnstileUTF16UnitsWithBufferBudget(buffer, conversationTurnstileString(key))
			if errUnits != nil {
				return errUnits
			}
			if err := writeConversationTurnstileJSONStringUnits(buffer, units); err != nil {
				return err
			}
		}
		buffer.WriteByte(':')
		if err := writeConversationTurnstileJSON(buffer, item, seen, depth+1, nodes); err != nil {
			return err
		}
		written++
	}
	buffer.WriteByte('}')
	return nil
}

func writeConversationTurnstileJSON(buffer *conversationTurnstileLimitedBuffer, value any, seen map[conversationTurnstileJSONVisit]bool, depth int, nodes *int) error {
	if buffer.err != nil {
		return buffer.err
	}
	if buffer.ctx != nil {
		if err := buffer.ctx.Err(); err != nil {
			return err
		}
	}
	if depth > conversationTurnstileMaxJSONDepth {
		return conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile JSON exceeds depth %d", conversationTurnstileMaxJSONDepth)}
	}
	(*nodes)++
	if *nodes > conversationTurnstileMaxJSONNodes {
		return conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile JSON exceeds %d nodes", conversationTurnstileMaxJSONNodes)}
	}
	switch typed := value.(type) {
	case *conversationTurnstileBoxedPrimitive:
		if typed == nil {
			buffer.WriteString("null")
			return nil
		}
		return writeConversationTurnstileJSON(buffer, typed.value, seen, depth+1, nodes)
	case *conversationTurnstileOrderedMap:
		return writeConversationOrderedObject(buffer, typed, seen, depth, nodes)
	case *conversationTurnstileProcessMapRef:
		buffer.WriteString("{}")
		return nil
	case *conversationTurnstileWeakSet:
		buffer.WriteString("{}")
		return nil
	case conversationTurnstileObjectRef:
		buffer.WriteString("{}")
		return nil
	case conversationTurnstileBrowserObject:
		buffer.WriteString("{}")
		return nil
	case *conversationTurnstileArray:
		if typed == nil {
			buffer.WriteString("null")
			return nil
		}
		visit := conversationTurnstileJSONVisit{kind: 'a', ptr: reflect.ValueOf(typed).Pointer()}
		if seen[visit] {
			return fmt.Errorf("conversation turnstile JSON contains a cycle")
		}
		seen[visit] = true
		defer delete(seen, visit)
		return writeConversationJSONArray(buffer, typed.items, seen, depth, nodes)
	case []any:
		if typed == nil {
			buffer.WriteString("null")
			return nil
		}
		visit := conversationTurnstileJSONVisit{kind: 'a', ptr: reflect.ValueOf(typed).Pointer()}
		if visit.ptr != 0 && seen[visit] {
			return fmt.Errorf("conversation turnstile JSON contains a cycle")
		}
		if visit.ptr != 0 {
			seen[visit] = true
			defer delete(seen, visit)
		}
		return writeConversationJSONArray(buffer, typed, seen, depth, nodes)
	case map[string]any:
		if buffer.reserve != nil {
			if err := buffer.reserve(len(typed) * 16); err != nil {
				return err
			}
		}
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		conversationTurnstileSortStringKeys(keys)
		buffer.WriteByte('{')
		written := 0
		for _, key := range keys {
			item := typed[key]
			if conversationTurnstileJSONUnsupported(item) {
				continue
			}
			if written > 0 {
				buffer.WriteByte(',')
			}
			units, errUnits := conversationTurnstileUTF16UnitsWithBufferBudget(buffer, key)
			if errUnits != nil {
				return errUnits
			}
			if err := writeConversationTurnstileJSONStringUnits(buffer, units); err != nil {
				return err
			}
			buffer.WriteByte(':')
			if err := writeConversationTurnstileJSON(buffer, item, seen, depth+1, nodes); err != nil {
				return err
			}
			written++
		}
		buffer.WriteByte('}')
		return nil
	case conversationTurnstileCallable, conversationTurnstileUndefinedValue:
		buffer.WriteString("null")
		return nil
	case string:
		units, err := conversationTurnstileUTF16UnitsWithBufferBudget(buffer, typed)
		if err != nil {
			return err
		}
		return writeConversationTurnstileJSONStringUnits(buffer, units)
	case conversationTurnstileJSString:
		return writeConversationTurnstileJSONStringUnits(buffer, typed.units)
	case *conversationTurnstileLocationRef:
		buffer.WriteString("{}")
		return nil
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			buffer.WriteString("null")
			return nil
		}
		if typed == 0 {
			buffer.WriteByte('0')
			return nil
		}
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	buffer.Write(payload)
	return nil
}

func conversationTurnstileUTF16UnitsWithBufferBudget(buffer *conversationTurnstileLimitedBuffer, value string) ([]uint16, error) {
	if buffer != nil && buffer.reserve != nil {
		if err := buffer.reserve(conversationTurnstileUTF16Length(value) * 2); err != nil {
			return nil, err
		}
	}
	return conversationTurnstileUTF16Units(value), nil
}

func writeConversationTurnstileJSONStringUnits(buffer *conversationTurnstileLimitedBuffer, units []uint16) error {
	const hexadecimal = "0123456789abcdef"
	writeEscapedUnit := func(unit uint16) {
		_, _ = buffer.WriteString(`\u`)
		_ = buffer.WriteByte(hexadecimal[(unit>>12)&0xf])
		_ = buffer.WriteByte(hexadecimal[(unit>>8)&0xf])
		_ = buffer.WriteByte(hexadecimal[(unit>>4)&0xf])
		_ = buffer.WriteByte(hexadecimal[unit&0xf])
	}
	_ = buffer.WriteByte('"')
	for index := 0; index < len(units); index++ {
		unit := units[index]
		switch unit {
		case '"', '\\':
			_ = buffer.WriteByte('\\')
			_ = buffer.WriteByte(byte(unit))
		case '\b':
			_, _ = buffer.WriteString(`\b`)
		case '\f':
			_, _ = buffer.WriteString(`\f`)
		case '\n':
			_, _ = buffer.WriteString(`\n`)
		case '\r':
			_, _ = buffer.WriteString(`\r`)
		case '\t':
			_, _ = buffer.WriteString(`\t`)
		default:
			if unit < 0x20 {
				writeEscapedUnit(unit)
				continue
			}
			if unit >= 0xd800 && unit <= 0xdbff {
				if index+1 < len(units) && units[index+1] >= 0xdc00 && units[index+1] <= 0xdfff {
					runeValue := utf16.DecodeRune(rune(unit), rune(units[index+1]))
					_, _ = buffer.WriteString(string(runeValue))
					index++
					continue
				}
				writeEscapedUnit(unit)
				continue
			}
			if unit >= 0xdc00 && unit <= 0xdfff {
				writeEscapedUnit(unit)
				continue
			}
			_, _ = buffer.WriteString(string(rune(unit)))
		}
	}
	_ = buffer.WriteByte('"')
	return buffer.err
}

func conversationTurnstileJSONUnsupported(value any) bool {
	switch typed := value.(type) {
	case conversationTurnstileCallable, conversationTurnstileUndefinedValue:
		return true
	case conversationTurnstileObjectRef:
		return conversationTurnstileCallableObjectPath(typed.path)
	default:
		return false
	}
}

func conversationTurnstileCallableObjectPath(path string) bool {
	if conversationTurnstileBrowserNativeObjectPath(path) {
		return true
	}
	switch path {
	case "window.Array", "window.Date", "window.Object", "window.String", "window.Reflect.set", "window.Reflect.set.bind", "window.Reflect.construct", "window.WeakSet", "window.Number", "window.Number.isSafeInteger",
		"window.Array.isArray", "window.Array.from",
		"window.Date.now", "window.performance.now", "window.Object.create", "window.Object.keys",
		"window.Math.random", "window.Math.abs", "window.String.fromCharCode":
		return true
	default:
		return false
	}
}
