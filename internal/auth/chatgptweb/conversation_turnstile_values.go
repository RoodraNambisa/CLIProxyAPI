package chatgptweb

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
)

func conversationTurnstileStrings(values []string) *conversationTurnstileArray {
	out := make([]any, len(values))
	for index := range values {
		out[index] = values[index]
	}
	return conversationTurnstileArrayValue(out)
}

func conversationTurnstileNativeObjectPath(path string) bool {
	if conversationTurnstileBrowserNativeObjectPath(path) {
		return true
	}
	switch path {
	case "window", "window.Array", "window.Date", "window.Math", "window.Reflect", "window.performance", "window.WeakSet", "window.Number", "window.Number.isSafeInteger",
		"window.localStorage", "window.Object", "window.String",
		"window.Array.isArray", "window.Array.from",
		"window.Date.now", "window.Reflect.set", "window.Reflect.set.bind", "window.Reflect.construct", "window.performance.now", "window.Object.create",
		"window.Object.keys", "window.Math.random", "window.Math.abs",
		"window.String.fromCharCode":
		return true
	default:
		return false
	}
}

func conversationTurnstileString(value any) string {
	converted, err := conversationTurnstileStringLimited(value, conversationTurnstileMaxValueBytes)
	if err != nil {
		return ""
	}
	return converted
}

func conversationTurnstileStringLimited(value any, maxBytes int) (string, error) {
	return conversationTurnstileStringLimitedContext(nil, value, maxBytes, nil, nil)
}

func conversationTurnstileStringLimitedContext(ctx context.Context, value any, maxBytes int, charge, reserve func(int) error) (string, error) {
	if maxBytes <= 0 {
		return "", conversationTurnstileFatalError{message: "conversation turnstile string limit is invalid"}
	}
	buffer := &conversationTurnstileLimitedBuffer{ctx: ctx, max: maxBytes, charge: charge, reserve: reserve}
	nodes := 0
	if err := writeConversationTurnstileString(buffer, value, make(map[conversationTurnstileJSONVisit]bool), 0, &nodes); err != nil {
		return "", err
	}
	if buffer.err != nil {
		return "", buffer.err
	}
	if reserve != nil {
		if err := reserve(buffer.Len()); err != nil {
			return "", err
		}
	}
	return buffer.String(), nil
}

func writeConversationTurnstileString(buffer *conversationTurnstileLimitedBuffer, value any, seen map[conversationTurnstileJSONVisit]bool, depth int, nodes *int) error {
	if buffer.err != nil {
		return buffer.err
	}
	if buffer.ctx != nil {
		if err := buffer.ctx.Err(); err != nil {
			return err
		}
	}
	if depth > conversationTurnstileMaxJSONDepth {
		return conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile string conversion exceeds depth %d", conversationTurnstileMaxJSONDepth)}
	}
	(*nodes)++
	if *nodes > conversationTurnstileMaxJSONNodes {
		return conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile string conversion exceeds %d nodes", conversationTurnstileMaxJSONNodes)}
	}
	switch typed := value.(type) {
	case conversationTurnstileUndefinedValue:
		_, _ = buffer.WriteString("undefined")
	case nil:
		_, _ = buffer.WriteString("null")
	case string:
		_, _ = buffer.WriteString(typed)
	case conversationTurnstileObjectRef:
		if replacement, ok := conversationTurnstileGlobalObjectString(typed.path); ok {
			_, _ = buffer.WriteString(replacement)
		} else {
			_, _ = buffer.WriteString("[object Object]")
		}
	case conversationTurnstileJSString:
		_, _ = buffer.WriteUTF16(typed.units)
	case *conversationTurnstileLocationRef:
		if typed == nil {
			_, _ = buffer.WriteString("null")
		} else {
			_, _ = buffer.WriteString(typed.href)
		}
	case json.Number:
		parsed, err := typed.Float64()
		if err != nil {
			_, _ = buffer.WriteString("NaN")
		} else {
			_, _ = buffer.WriteString(conversationTurnstileFormatNumber(parsed))
		}
	case float64:
		_, _ = buffer.WriteString(conversationTurnstileFormatNumber(typed))
	case float32:
		_, _ = buffer.WriteString(strconv.FormatFloat(float64(typed), 'f', -1, 32))
	case int:
		_, _ = buffer.WriteString(strconv.Itoa(typed))
	case int64:
		_, _ = buffer.WriteString(strconv.FormatInt(typed, 10))
	case bool:
		_, _ = buffer.WriteString(strconv.FormatBool(typed))
	case *conversationTurnstileBoxedPrimitive:
		if typed != nil {
			return writeConversationTurnstileString(buffer, typed.value, seen, depth+1, nodes)
		}
	case *conversationTurnstileArray:
		if typed == nil {
			return nil
		}
		visit := conversationTurnstileJSONVisit{kind: 's', ptr: reflect.ValueOf(typed).Pointer()}
		if seen[visit] {
			return conversationTurnstileFatalError{message: "conversation turnstile string conversion contains a cycle"}
		}
		seen[visit] = true
		defer delete(seen, visit)
		for index, item := range typed.items {
			if index > 0 {
				_ = buffer.WriteByte(',')
			}
			if item == nil || isConversationTurnstileUndefined(item) {
				continue
			}
			if err := writeConversationTurnstileString(buffer, item, seen, depth+1, nodes); err != nil {
				return err
			}
		}
	case []any:
		if typed == nil {
			return nil
		}
		visit := conversationTurnstileJSONVisit{kind: 's', ptr: reflect.ValueOf(typed).Pointer()}
		if visit.ptr != 0 && seen[visit] {
			return conversationTurnstileFatalError{message: "conversation turnstile string conversion contains a cycle"}
		}
		if visit.ptr != 0 {
			seen[visit] = true
			defer delete(seen, visit)
		}
		for index, item := range typed {
			if index > 0 {
				_ = buffer.WriteByte(',')
			}
			if item == nil || isConversationTurnstileUndefined(item) {
				continue
			}
			if err := writeConversationTurnstileString(buffer, item, seen, depth+1, nodes); err != nil {
				return err
			}
		}
	case []string:
		for index, item := range typed {
			if index > 0 {
				_ = buffer.WriteByte(',')
			}
			_, _ = buffer.WriteString(item)
		}
	case *conversationTurnstileOrderedMap:
		_, _ = buffer.WriteString("[object Object]")
	case *conversationTurnstileProcessMapRef:
		_, _ = buffer.WriteString("[object Map]")
	case *conversationTurnstileWeakSet:
		_, _ = buffer.WriteString("[object WeakSet]")
	case conversationTurnstileBrowserObject:
		_, _ = buffer.WriteString(conversationTurnstileBrowserObjectValueString(typed))
	case conversationTurnstileCallable:
		_, _ = buffer.WriteString("function () { [native code] }")
	case map[string]any:
		_, _ = buffer.WriteString("[object Object]")
	default:
		_, _ = buffer.WriteString(fmt.Sprint(value))
	}
	return buffer.err
}

func conversationTurnstileGlobalObjectString(path string) (string, bool) {
	if value, ok := conversationTurnstileBrowserObjectString(path); ok {
		return value, true
	}
	switch path {
	case "window.Array":
		return "function Array() { [native code] }", true
	case "window.Math":
		return "[object Math]", true
	case "window.Reflect":
		return "[object Reflect]", true
	case "window.performance":
		return "[object Performance]", true
	case "window.localStorage":
		return "[object Storage]", true
	case "window.Object":
		return "function Object() { [native code] }", true
	case "window.String":
		return "function String() { [native code] }", true
	case "window.Number":
		return "function Number() { [native code] }", true
	case "window.Number.isSafeInteger":
		return "function isSafeInteger() { [native code] }", true
	case "window.WeakSet":
		return "function WeakSet() { [native code] }", true
	case "window.Array.isArray":
		return "function isArray() { [native code] }", true
	case "window.Array.from":
		return "function from() { [native code] }", true
	case "window.Date":
		return "function Date() { [native code] }", true
	case "window.Date.now":
		return "function now() { [native code] }", true
	case "window.Reflect.set":
		return "function set() { [native code] }", true
	case "window.Reflect.set.bind":
		return "function bind() { [native code] }", true
	case "window.Reflect.construct":
		return "function construct() { [native code] }", true
	case "window.performance.now":
		return "function () { [native code] }", true
	case "window.Object.create":
		return "function create() { [native code] }", true
	case "window.Object.keys":
		return "function keys() { [native code] }", true
	case "window.Math.random":
		return "function random() { [native code] }", true
	case "window.Math.abs":
		return "function abs() { [native code] }", true
	case "window.String.fromCharCode":
		return "function fromCharCode() { [native code] }", true
	default:
		return "", false
	}
}

func conversationTurnstileFormatNumber(value float64) string {
	if math.IsNaN(value) {
		return "NaN"
	}
	if math.IsInf(value, 1) {
		return "Infinity"
	}
	if math.IsInf(value, -1) {
		return "-Infinity"
	}
	if value == 0 {
		return "0"
	}
	absolute := math.Abs(value)
	if absolute >= 1e-6 && absolute < 1e21 {
		return strconv.FormatFloat(value, 'f', -1, 64)
	}
	formatted := strconv.FormatFloat(value, 'e', -1, 64)
	mantissa, exponent, found := strings.Cut(formatted, "e")
	if !found {
		return formatted
	}
	sign := ""
	if strings.HasPrefix(exponent, "+") || strings.HasPrefix(exponent, "-") {
		sign = exponent[:1]
		exponent = exponent[1:]
	}
	exponent = strings.TrimLeft(exponent, "0")
	if exponent == "" {
		exponent = "0"
	}
	return mantissa + "e" + sign + exponent
}

func conversationTurnstileNumber(value any) (float64, bool) {
	switch typed := value.(type) {
	case conversationTurnstileUndefinedValue:
		return math.NaN(), true
	case conversationTurnstileExplicitNullValue:
		return 0, true
	case nil:
		return 0, true
	case json.Number:
		parsed, err := typed.Float64()
		return parsed, err == nil
	case float64:
		return typed, true
	case float32:
		return float64(typed), true
	case int:
		return float64(typed), true
	case int64:
		return float64(typed), true
	case bool:
		if typed {
			return 1, true
		}
		return 0, true
	case string:
		return parseConversationTurnstileNumberString(strings.TrimSpace(typed))
	case conversationTurnstileJSString:
		return conversationTurnstileNumber(conversationTurnstileStringFromUTF16(typed.units))
	default:
		return 0, false
	}
}

func parseConversationTurnstileNumberString(value string) (float64, bool) {
	if value == "" {
		return 0, true
	}
	if len(value) > 2 && value[0] == '0' {
		base := 0
		switch value[1] {
		case 'x', 'X':
			base = 16
		case 'b', 'B':
			base = 2
		case 'o', 'O':
			base = 8
		}
		if base != 0 {
			parsed := float64(0)
			for _, character := range value[2:] {
				digit := -1
				switch {
				case character >= '0' && character <= '9':
					digit = int(character - '0')
				case character >= 'a' && character <= 'f':
					digit = int(character-'a') + 10
				case character >= 'A' && character <= 'F':
					digit = int(character-'A') + 10
				}
				if digit < 0 || digit >= base {
					return math.NaN(), false
				}
				parsed = parsed*float64(base) + float64(digit)
			}
			return parsed, true
		}
	}
	parsed, err := strconv.ParseFloat(value, 64)
	return parsed, err == nil || math.IsInf(parsed, 0)
}

func conversationTurnstileToIntegerOrInfinity(value float64) float64 {
	if math.IsNaN(value) || value == 0 {
		return 0
	}
	if math.IsInf(value, 0) {
		return value
	}
	return math.Trunc(value)
}

func conversationTurnstileToUint32(value float64) uint32 {
	if math.IsNaN(value) || math.IsInf(value, 0) || value == 0 {
		return 0
	}
	const modulus = float64(uint64(1) << 32)
	integer := math.Mod(math.Trunc(value), modulus)
	if integer < 0 {
		integer += modulus
	}
	return uint32(integer)
}

func conversationTurnstileIsString(value any) bool {
	switch value.(type) {
	case string, conversationTurnstileJSString:
		return true
	default:
		return false
	}
}

func isConversationTurnstileUndefined(value any) bool {
	_, ok := value.(conversationTurnstileUndefinedValue)
	return ok
}

func conversationTurnstileStrictEqual(left, right any) bool {
	leftNumber, leftIsNumber := conversationTurnstileNumberPrimitive(left)
	rightNumber, rightIsNumber := conversationTurnstileNumberPrimitive(right)
	if leftIsNumber || rightIsNumber {
		return leftIsNumber && rightIsNumber && !math.IsNaN(leftNumber) && !math.IsNaN(rightNumber) && leftNumber == rightNumber
	}
	switch leftValue := left.(type) {
	case conversationTurnstileUndefinedValue:
		return isConversationTurnstileUndefined(right)
	case nil:
		return right == nil
	case string:
		return conversationTurnstileStringEqual(leftValue, right)
	case conversationTurnstileJSString:
		return conversationTurnstileStringEqual(leftValue, right)
	case bool:
		rightValue, ok := right.(bool)
		return ok && leftValue == rightValue
	case *conversationTurnstileOrderedMap:
		rightValue, ok := right.(*conversationTurnstileOrderedMap)
		return ok && leftValue == rightValue
	case *conversationTurnstileProcessMapRef:
		rightValue, ok := right.(*conversationTurnstileProcessMapRef)
		return ok && leftValue == rightValue
	case *conversationTurnstileWeakSet:
		rightValue, ok := right.(*conversationTurnstileWeakSet)
		return ok && leftValue == rightValue
	case conversationTurnstileObjectRef:
		rightValue, ok := right.(conversationTurnstileObjectRef)
		return ok && leftValue.path == rightValue.path
	case *conversationTurnstileLocationRef:
		rightValue, ok := right.(*conversationTurnstileLocationRef)
		return ok && leftValue == rightValue
	case []any:
		rightValue, ok := right.([]any)
		return ok && reflect.ValueOf(leftValue).Pointer() == reflect.ValueOf(rightValue).Pointer() && len(leftValue) == len(rightValue)
	case *conversationTurnstileArray:
		rightValue, ok := right.(*conversationTurnstileArray)
		return ok && leftValue == rightValue
	case *conversationTurnstileBoxedPrimitive:
		rightValue, ok := right.(*conversationTurnstileBoxedPrimitive)
		return ok && leftValue == rightValue
	case *conversationTurnstileDOMElement:
		rightValue, ok := right.(*conversationTurnstileDOMElement)
		return ok && leftValue == rightValue
	case *conversationTurnstileCanvasContext:
		rightValue, ok := right.(*conversationTurnstileCanvasContext)
		return ok && leftValue == rightValue
	case *conversationTurnstileWebGLExtension:
		rightValue, ok := right.(*conversationTurnstileWebGLExtension)
		return ok && leftValue == rightValue
	case conversationTurnstileCallable:
		rightValue, ok := right.(conversationTurnstileCallable)
		return ok && leftValue.identity != nil && leftValue.identity == rightValue.identity
	default:
		return false
	}
}

func conversationTurnstileStringEqual(left, right any) bool {
	switch leftValue := left.(type) {
	case string:
		switch rightValue := right.(type) {
		case string:
			return leftValue == rightValue
		case conversationTurnstileJSString:
			return conversationTurnstileStringUnitsEqual(leftValue, rightValue.units)
		}
	case conversationTurnstileJSString:
		switch rightValue := right.(type) {
		case string:
			return conversationTurnstileStringUnitsEqual(rightValue, leftValue.units)
		case conversationTurnstileJSString:
			if len(leftValue.units) != len(rightValue.units) {
				return false
			}
			for index := range leftValue.units {
				if leftValue.units[index] != rightValue.units[index] {
					return false
				}
			}
			return true
		}
	}
	return false
}

func conversationTurnstileNumberPrimitive(value any) (float64, bool) {
	switch value.(type) {
	case json.Number, float64, float32, int, int64:
		return conversationTurnstileNumber(value)
	default:
		return 0, false
	}
}

func (vm *conversationTurnstileVM) lessThan(left, right any) (bool, error) {
	leftPrimitive, err := vm.primitive(left)
	if err != nil {
		return false, err
	}
	rightPrimitive, err := vm.primitive(right)
	if err != nil {
		return false, err
	}
	if conversationTurnstileIsString(leftPrimitive) && conversationTurnstileIsString(rightPrimitive) {
		leftUnits, err := vm.runtimeUTF16(leftPrimitive)
		if err != nil {
			return false, err
		}
		rightUnits, err := vm.runtimeUTF16(rightPrimitive)
		if err != nil {
			return false, err
		}
		if err = vm.chargeRuntimeWork((len(leftUnits) + len(rightUnits)) * 2); err != nil {
			return false, err
		}
		for index := 0; index < len(leftUnits) && index < len(rightUnits); index++ {
			if leftUnits[index] != rightUnits[index] {
				return leftUnits[index] < rightUnits[index], nil
			}
		}
		return len(leftUnits) < len(rightUnits), nil
	}
	leftNumber, leftOK, err := vm.number(leftPrimitive)
	if err != nil {
		return false, err
	}
	rightNumber, rightOK, err := vm.number(rightPrimitive)
	if err != nil {
		return false, err
	}
	return leftOK && rightOK && !math.IsNaN(leftNumber) && !math.IsNaN(rightNumber) && leftNumber < rightNumber, nil
}

func absConversationTurnstileNumber(value float64) float64 {
	if value < 0 {
		return -value
	}
	return value
}

func conversationTurnstileUTF16Units(value string) []uint16 {
	units := make([]uint16, 0, len(value))
	for offset := 0; offset < len(value); {
		first, second, count, width := conversationTurnstileNextUTF16(value, offset)
		units = append(units, first)
		if count == 2 {
			units = append(units, second)
		}
		offset += width
	}
	return units
}

func conversationTurnstileUTF16Length(value string) int {
	length := 0
	for offset := 0; offset < len(value); {
		_, _, count, width := conversationTurnstileNextUTF16(value, offset)
		length += count
		offset += width
	}
	return length
}

func conversationTurnstileStringUnitsEqual(value string, units []uint16) bool {
	position := 0
	for offset := 0; offset < len(value); {
		first, second, count, width := conversationTurnstileNextUTF16(value, offset)
		if position >= len(units) || units[position] != first {
			return false
		}
		position++
		if count == 2 {
			if position >= len(units) || units[position] != second {
				return false
			}
			position++
		}
		offset += width
	}
	return position == len(units)
}
