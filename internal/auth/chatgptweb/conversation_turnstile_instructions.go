package chatgptweb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
)

func conversationTurnstileMapKey(value any) string {
	switch typed := value.(type) {
	case conversationTurnstileUndefinedValue:
		return "u:"
	case nil:
		return "l:"
	case json.Number:
		parsed, err := typed.Float64()
		if err != nil {
			return "n:nan"
		}
		return conversationTurnstileNumberMapKey(parsed)
	case float64:
		return conversationTurnstileNumberMapKey(typed)
	case float32:
		return conversationTurnstileNumberMapKey(float64(typed))
	case int:
		return conversationTurnstileNumberMapKey(float64(typed))
	case int64:
		return conversationTurnstileNumberMapKey(float64(typed))
	case bool:
		return "b:" + strconv.FormatBool(typed)
	case string:
		return conversationTurnstileUTF16MapKey(conversationTurnstileUTF16Units(typed))
	case conversationTurnstileJSString:
		return conversationTurnstileUTF16MapKey(typed.units)
	case conversationTurnstileCallable:
		return fmt.Sprintf("f:%p", typed.identity)
	case conversationTurnstileObjectRef:
		return "o:global:" + typed.path
	case *conversationTurnstileOrderedMap:
		return fmt.Sprintf("o:ordered:%p", typed)
	case *conversationTurnstileProcessMapRef:
		return fmt.Sprintf("o:process-map:%p", typed)
	case *conversationTurnstileWeakSet:
		return fmt.Sprintf("o:weak-set:%p", typed)
	case *conversationTurnstileLocationRef:
		return fmt.Sprintf("o:location:%p", typed)
	case *conversationTurnstileArray:
		return fmt.Sprintf("o:array:%p", typed)
	case *conversationTurnstileBoxedPrimitive:
		return fmt.Sprintf("o:boxed:%p", typed)
	case map[string]any:
		return fmt.Sprintf("o:map:%x", reflect.ValueOf(typed).Pointer())
	case []any:
		return fmt.Sprintf("o:slice:%x:%d:%d", reflect.ValueOf(typed).Pointer(), len(typed), cap(typed))
	case []string:
		return fmt.Sprintf("o:string-slice:%x:%d:%d", reflect.ValueOf(typed).Pointer(), len(typed), cap(typed))
	default:
		return "v:" + fmt.Sprint(value)
	}
}

func conversationTurnstileNumberMapKey(value float64) string {
	if value == 0 {
		return "n:0"
	}
	if math.IsNaN(value) {
		return "n:nan"
	}
	return "n:" + strconv.FormatFloat(value, 'g', -1, 64)
}

func conversationTurnstilePropertyKey(value any) (any, string) {
	switch value.(type) {
	case string, conversationTurnstileJSString:
		return value, conversationTurnstileMapKey(value)
	default:
		converted := conversationTurnstileString(value)
		return converted, conversationTurnstileMapKey(converted)
	}
}

func conversationTurnstileUTF16MapKey(units []uint16) string {
	payload := make([]byte, 2+len(units)*2)
	payload[0] = 's'
	payload[1] = ':'
	for index, unit := range units {
		payload[2+index*2] = byte(unit >> 8)
		payload[3+index*2] = byte(unit)
	}
	return string(payload)
}

func conversationTurnstileSlice(value any) ([]any, bool) {
	switch typed := value.(type) {
	case *conversationTurnstileArray:
		if typed == nil {
			return nil, false
		}
		return typed.items, true
	case []any:
		return typed, true
	case []string:
		out := make([]any, len(typed))
		for index := range typed {
			out[index] = typed[index]
		}
		return out, true
	default:
		return nil, false
	}
}

func conversationTurnstileArrayValue(values []any) *conversationTurnstileArray {
	capacity := len(values)
	if capacity == 0 {
		capacity = 1
	}
	items := make([]any, len(values), capacity)
	copy(items, values)
	return &conversationTurnstileArray{items: items}
}

func (vm *conversationTurnstileVM) opNestedChallenge(args []any) (any, error) {
	if len(args) == 0 {
		return nil, nil
	}
	nestedChallenge, err := vm.runtimeString(args[0])
	if err != nil {
		return nil, err
	}
	if len(nestedChallenge) > base64.StdEncoding.EncodedLen(conversationTurnstileMaxBytes) {
		return nil, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile nested challenge exceeds %d bytes", conversationTurnstileMaxBytes)}
	}
	// The SDK serializes nested VMs behind the currently running VM. Awaiting
	// that queued promise blocks this instruction until the outer 500 ms
	// fallback resolves with the number of completed instructions.
	vm.deferred = true
	vm.set(9, conversationTurnstileArrayValue(nil))
	return nil, nil
}

func (vm *conversationTurnstileVM) opXOR(args []any) (any, error) {
	if len(args) < 2 {
		return nil, nil
	}
	value, err := vm.runtimeUTF16(vm.get(args[0]))
	if err != nil {
		return nil, err
	}
	key, err := vm.runtimeUTF16(vm.get(args[1]))
	if err != nil {
		return nil, err
	}
	if len(key) == 0 {
		return nil, nil
	}
	if err := vm.reserveRuntimeBytes(len(value) * 2); err != nil {
		return nil, err
	}
	result := append([]uint16(nil), value...)
	for index := range result {
		result[index] ^= key[index%len(key)]
	}
	vm.set(args[0], conversationTurnstileJSString{units: result})
	return nil, nil
}

func (vm *conversationTurnstileVM) opSetLiteral(args []any) (any, error) {
	if len(args) >= 2 {
		vm.set(args[0], args[1])
	}
	return nil, nil
}

func (vm *conversationTurnstileVM) opResult(args []any) (any, error) {
	if len(args) == 0 {
		return nil, nil
	}
	encoded, err := vm.base64EncodeBinaryString(args[0])
	if err != nil {
		return nil, err
	}
	if vm.settled {
		return nil, nil
	}
	vm.settled = true
	vm.result = encoded
	return nil, nil
}

func (vm *conversationTurnstileVM) opReject(args []any) (any, error) {
	if vm.settled {
		return nil, nil
	}
	vm.settled = true
	return nil, conversationTurnstileFatalError{message: "conversation turnstile challenge rejected"}
}

func (vm *conversationTurnstileVM) opAppend(args []any) (any, error) {
	if len(args) < 2 {
		return nil, nil
	}
	current := vm.get(args[0])
	incoming := vm.get(args[1])
	if array, ok := current.(*conversationTurnstileArray); ok && array != nil {
		if err := vm.reserveRuntimeBytes(16); err != nil {
			return nil, err
		}
		array.append(incoming)
		return nil, nil
	}
	if list, ok := conversationTurnstileSlice(current); ok {
		if err := vm.reserveRuntimeBytes((len(list) + 1) * 16); err != nil {
			return nil, err
		}
		vm.set(args[0], conversationTurnstileArrayValue(append(append([]any(nil), list...), incoming)))
		return nil, nil
	}
	leftPrimitive, err := vm.primitive(current)
	if err != nil {
		return nil, err
	}
	rightPrimitive, err := vm.primitive(incoming)
	if err != nil {
		return nil, err
	}
	if conversationTurnstileIsString(leftPrimitive) || conversationTurnstileIsString(rightPrimitive) {
		left, err := vm.runtimeString(leftPrimitive)
		if err != nil {
			return nil, err
		}
		right, err := vm.runtimeString(rightPrimitive)
		if err != nil {
			return nil, err
		}
		if err = vm.reserveRuntimeBytes(len(left) + len(right)); err != nil {
			return nil, err
		}
		vm.set(args[0], left+right)
		return nil, nil
	}
	left, _ := conversationTurnstileNumber(leftPrimitive)
	right, _ := conversationTurnstileNumber(rightPrimitive)
	vm.set(args[0], left+right)
	return nil, nil
}

func (vm *conversationTurnstileVM) opProperty(args []any) (any, error) {
	if len(args) >= 3 {
		object := vm.getAllowMissing(args[1])
		propertyValue := vm.get(args[2])
		if vm.fatalErr != nil {
			return nil, vm.fatalErr
		}
		propertyKey, err := vm.toPropertyKey(propertyValue)
		if err != nil {
			return nil, err
		}
		missingBase, propagatedMissing := vm.missingPropertyBase(args[1], object)
		value, err := vm.propertyWithKey(object, propertyKey)
		if err != nil {
			var fatal conversationTurnstileFatalError
			if propagatedMissing && !errors.As(err, &fatal) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && (vm.ctx == nil || vm.ctx.Err() == nil) {
				missingPath := vm.missingPropertyPath(missingBase, propertyKey)
				if vm.fatalErr != nil {
					return nil, vm.fatalErr
				}
				if missingPath != "" {
					return nil, vm.compatibilityError(SentinelCompatibilityMissingEnvironment, missingPath, err)
				}
			}
			return nil, err
		}
		vm.set(args[0], value)
		if missingBase != "" && isConversationTurnstileUndefined(value) && !vm.knownEnvironmentProperty(object, propertyKey) {
			missingPath := vm.missingPropertyPath(missingBase, propertyKey)
			if vm.fatalErr != nil {
				return nil, vm.fatalErr
			}
			vm.setMissingValue(args[0], missingPath)
		}
	}
	return nil, nil
}

func (vm *conversationTurnstileVM) opBoundProperty(args []any) (any, error) {
	if len(args) >= 3 {
		object := vm.getAllowMissing(args[1])
		propertyValue := vm.get(args[2])
		if vm.fatalErr != nil {
			return nil, vm.fatalErr
		}
		propertyKey, err := vm.toPropertyKey(propertyValue)
		if err != nil {
			return nil, err
		}
		missingBase, propagatedMissing := vm.missingPropertyBase(args[1], object)
		value, err := vm.bindPropertyWithKey(object, propertyKey)
		if err != nil {
			var fatal conversationTurnstileFatalError
			if propagatedMissing && !errors.As(err, &fatal) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && (vm.ctx == nil || vm.ctx.Err() == nil) {
				missingPath := vm.missingPropertyPath(missingBase, propertyKey)
				if vm.fatalErr != nil {
					return nil, vm.fatalErr
				}
				if missingPath != "" {
					return nil, vm.compatibilityError(SentinelCompatibilityMissingEnvironment, missingPath, err)
				}
			}
			return nil, err
		}
		vm.set(args[0], value)
		if missingBase != "" && isConversationTurnstileUndefined(value) && !vm.knownEnvironmentProperty(object, propertyKey) {
			missingPath := vm.missingPropertyPath(missingBase, propertyKey)
			if vm.fatalErr != nil {
				return nil, vm.fatalErr
			}
			vm.setMissingValue(args[0], missingPath)
		}
	}
	return nil, nil
}

func (vm *conversationTurnstileVM) opCall(args []any) (any, error) {
	if len(args) == 0 {
		return nil, nil
	}
	resolved, err := vm.resolve(args[1:])
	if err != nil {
		return nil, err
	}
	_, err = vm.callReferenced(args[0], resolved)
	return nil, err
}

func (vm *conversationTurnstileVM) opCopy(args []any) (any, error) {
	if len(args) >= 2 {
		missing := ""
		if vm.compatibilityErrors && vm.missingValues != nil {
			missing = vm.missingValues[conversationTurnstileMapKey(args[1])]
		}
		vm.set(args[0], vm.getAllowMissing(args[1]))
		if missing != "" {
			vm.setMissingValue(args[0], missing)
		}
	}
	return nil, nil
}

func (vm *conversationTurnstileVM) opScriptSource(args []any) (any, error) {
	if len(args) < 2 {
		return nil, nil
	}
	matcher, err := vm.compileRegexp(vm.get(args[1]))
	if err != nil {
		return nil, err
	}
	for _, source := range vm.scriptSources {
		match, matchErr := vm.regexpMatchIndices(matcher, source, false)
		if matchErr != nil {
			return nil, matchErr
		}
		if match != nil && match[0] != match[1] {
			matched := source[match[0]:match[1]]
			if err = vm.reserveRuntimeBytes(len(matched)); err != nil {
				return nil, err
			}
			vm.set(args[0], matched)
			return nil, nil
		}
	}
	vm.set(args[0], nil)
	return nil, nil
}

func (vm *conversationTurnstileVM) opProcessMap(args []any) (any, error) {
	if len(args) > 0 {
		if vm.processMap == nil {
			vm.processMap = &conversationTurnstileProcessMapRef{vm: vm}
		}
		vm.set(args[0], vm.processMap)
	}
	return nil, nil
}

func (vm *conversationTurnstileVM) opCallRaw(args []any) (any, error) {
	if len(args) < 2 {
		return nil, nil
	}
	_, err := vm.callReferenced(args[1], args[2:])
	if err != nil {
		if fatalErr := conversationTurnstileFatalInstructionError(vm.ctx, err); fatalErr != nil {
			return nil, fatalErr
		}
		vm.set(args[0], conversationTurnstileErrorString(err))
	}
	return nil, nil
}

func (vm *conversationTurnstileVM) opJSONParse(args []any) (any, error) {
	if len(args) < 2 {
		return nil, nil
	}
	input, err := vm.runtimeString(vm.get(args[1]))
	if err != nil {
		return nil, err
	}
	value, err := decodeConversationTurnstileJSONWithContextAndBudget(vm.ctx, []byte(input), vm.memoryBudget)
	if err != nil {
		if fatalErr := conversationTurnstileFatalInstructionError(vm.ctx, err); fatalErr != nil {
			return nil, fatalErr
		}
		return nil, conversationTurnstileJSError{name: "SyntaxError", message: err.Error()}
	}
	vm.set(args[0], value)
	return nil, nil
}

func (vm *conversationTurnstileVM) opJSONStringify(args []any) (any, error) {
	if len(args) < 2 {
		return nil, nil
	}
	value := vm.get(args[1])
	if conversationTurnstileJSONUnsupported(value) {
		vm.set(args[0], conversationTurnstileUndefined)
		return nil, nil
	}
	payload, err := marshalConversationTurnstileJSONLimitedContext(
		vm.ctx,
		value,
		conversationTurnstileMaxValueBytes,
		vm.chargeRuntimeWork,
		vm.reserveRuntimeBytes,
	)
	if err != nil {
		return nil, err
	}
	if err = vm.reserveRuntimeBytes(len(payload)); err != nil {
		return nil, err
	}
	vm.set(args[0], string(payload))
	return nil, nil
}

func (vm *conversationTurnstileVM) opPromiseResolve(args []any) (any, error) {
	if len(args) < 2 {
		return nil, nil
	}
	value, settled, err := vm.resolveThenable(vm.get(args[1]), 0)
	if err != nil {
		return nil, err
	}
	if !settled {
		vm.deferred = true
		vm.set(9, conversationTurnstileArrayValue(nil))
		return nil, nil
	}
	vm.set(args[0], value)
	return nil, nil
}

func (vm *conversationTurnstileVM) resolveThenable(value any, depth int) (any, bool, error) {
	if depth > conversationTurnstileMaxQueueDepth {
		return nil, true, conversationTurnstileTypeError("chaining cycle detected for promise")
	}
	var then any
	switch value.(type) {
	case *conversationTurnstileOrderedMap, map[string]any:
		var err error
		then, err = vm.property(value, "then")
		if err != nil {
			return nil, true, err
		}
	default:
		return value, true, nil
	}
	if _, callable := then.(conversationTurnstileCallable); !callable {
		objectRef, isObjectRef := then.(conversationTurnstileObjectRef)
		if !isObjectRef || !conversationTurnstileCallableObjectPath(objectRef.path) {
			return value, true, nil
		}
	}
	settled := false
	rejected := false
	var resolved any = conversationTurnstileUndefined
	resolve := newConversationTurnstileCallable(func(args []any) (any, error) {
		if !settled {
			settled = true
			if len(args) > 0 {
				resolved = args[0]
			}
		}
		return conversationTurnstileUndefined, nil
	})
	reject := newConversationTurnstileCallable(func(args []any) (any, error) {
		if !settled {
			settled = true
			rejected = true
			if len(args) > 0 {
				resolved = args[0]
			}
		}
		return conversationTurnstileUndefined, nil
	})
	if _, err := vm.call(then, []any{resolve, reject}); err != nil {
		if fatalErr := conversationTurnstileFatalInstructionError(vm.ctx, err); fatalErr != nil {
			return nil, true, fatalErr
		}
		if !settled {
			return nil, true, err
		}
	}
	if !settled {
		return nil, false, nil
	}
	if rejected {
		message, err := vm.runtimeString(resolved)
		if err != nil {
			return nil, true, err
		}
		return nil, true, conversationTurnstileThrownValue{text: message}
	}
	if conversationTurnstileStrictEqual(value, resolved) {
		return nil, true, conversationTurnstileTypeError("chaining cycle detected for promise")
	}
	return vm.resolveThenable(resolved, depth+1)
}

func (vm *conversationTurnstileVM) opCallResult(args []any) (any, error) {
	if len(args) < 2 {
		return nil, nil
	}
	resolved, err := vm.resolve(args[2:])
	if err != nil {
		return nil, err
	}
	value, err := vm.callReferenced(args[1], resolved)
	if err == nil {
		var settled bool
		value, settled, err = vm.resolveThenable(value, 0)
		if err == nil && !settled {
			vm.deferred = true
			vm.set(9, conversationTurnstileArrayValue(nil))
			return nil, nil
		}
	}
	if err != nil {
		if fatalErr := conversationTurnstileFatalInstructionError(vm.ctx, err); fatalErr != nil {
			return nil, fatalErr
		}
		vm.set(args[0], conversationTurnstileErrorString(err))
		return nil, nil
	}
	vm.set(args[0], value)
	return nil, nil
}

func (vm *conversationTurnstileVM) opBase64Decode(args []any) (any, error) {
	if len(args) == 0 {
		return nil, nil
	}
	encoded, err := vm.runtimeString(vm.get(args[0]))
	if err != nil {
		return nil, err
	}
	if err = vm.reserveRuntimeBytes(len(encoded) + 3); err != nil {
		return nil, err
	}
	encoded = strings.Map(func(character rune) rune {
		switch character {
		case ' ', '\t', '\r', '\n', '\f':
			return -1
		default:
			return character
		}
	}, encoded)
	if err = vm.chargeRuntimeWork(len(encoded)); err != nil {
		return nil, err
	}
	if len(encoded)%4 == 0 {
		encoded = strings.TrimSuffix(encoded, "=")
		encoded = strings.TrimSuffix(encoded, "=")
	}
	if len(encoded)%4 == 1 {
		return nil, base64.CorruptInputError(len(encoded))
	}
	for index := 0; index < len(encoded); index++ {
		character := encoded[index]
		if !((character >= 'A' && character <= 'Z') ||
			(character >= 'a' && character <= 'z') ||
			(character >= '0' && character <= '9') ||
			character == '+' || character == '/') {
			return nil, base64.CorruptInputError(index)
		}
	}
	decodedSize := base64.RawStdEncoding.DecodedLen(len(encoded))
	if err := vm.reserveRuntimeBytes(decodedSize * 3); err != nil {
		return nil, err
	}
	decoded, err := base64.RawStdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	units := make([]uint16, len(decoded))
	for index, value := range decoded {
		units[index] = uint16(value)
	}
	vm.set(args[0], conversationTurnstileJSString{units: units})
	return nil, nil
}

func (vm *conversationTurnstileVM) opBase64Encode(args []any) (any, error) {
	if len(args) > 0 {
		value, err := vm.base64EncodeBinaryString(vm.get(args[0]))
		if err != nil {
			return nil, err
		}
		vm.set(args[0], value)
	}
	return nil, nil
}

func (vm *conversationTurnstileVM) base64EncodeBinaryString(value any) (string, error) {
	units, err := vm.runtimeUTF16(value)
	if err != nil {
		return "", err
	}
	encodedSize := base64.StdEncoding.EncodedLen(len(units))
	if err = vm.reserveRuntimeBytes(len(units) + encodedSize); err != nil {
		return "", err
	}
	bytesValue := make([]byte, len(units))
	for index, unit := range units {
		if unit > 0xff {
			return "", fmt.Errorf("conversation turnstile btoa input contains a code unit above 255")
		}
		bytesValue[index] = byte(unit)
	}
	return base64.StdEncoding.EncodeToString(bytesValue), nil
}

func (vm *conversationTurnstileVM) opIfEqual(args []any) (any, error) {
	if len(args) < 3 {
		return nil, nil
	}
	equal, err := vm.strictEqual(vm.get(args[0]), vm.get(args[1]))
	if err != nil || !equal {
		return nil, err
	}
	_, err = vm.call(vm.get(args[2]), args[3:])
	return nil, err
}

func (vm *conversationTurnstileVM) opIfElapsed(args []any) (any, error) {
	if len(args) < 4 {
		return nil, nil
	}
	left, leftOK, err := vm.number(vm.get(args[0]))
	if err != nil {
		return nil, err
	}
	right, rightOK, err := vm.number(vm.get(args[1]))
	if err != nil {
		return nil, err
	}
	threshold, thresholdOK, err := vm.number(vm.get(args[2]))
	if err != nil {
		return nil, err
	}
	delta := left - right
	if !leftOK || !rightOK || !thresholdOK || math.IsNaN(left) || math.IsNaN(right) || math.IsNaN(threshold) || math.IsNaN(delta) || absConversationTurnstileNumber(delta) <= threshold {
		return nil, nil
	}
	_, err = vm.call(vm.get(args[3]), args[4:])
	return nil, err
}

func (vm *conversationTurnstileVM) opNestedQueue(args []any) (_ any, err error) {
	if len(args) < 2 {
		return nil, nil
	}
	queue, ok := conversationTurnstileSlice(args[1])
	if !ok {
		return nil, nil
	}
	previous := vm.get(9)
	vm.set(9, queue)
	defer func() { vm.set(9, previous) }()
	if err = vm.runQueue(); err != nil {
		if fatalErr := conversationTurnstileFatalInstructionError(vm.ctx, err); fatalErr != nil {
			return nil, fatalErr
		}
		vm.set(args[0], conversationTurnstileErrorString(err))
	}
	return nil, nil
}

func (vm *conversationTurnstileVM) opIfDefined(args []any) (any, error) {
	if len(args) < 2 || isConversationTurnstileUndefined(vm.getAllowMissing(args[0])) {
		return nil, nil
	}
	_, err := vm.call(vm.get(args[1]), args[2:])
	return nil, err
}

func (vm *conversationTurnstileVM) opRemove(args []any) (any, error) {
	if len(args) < 2 {
		return nil, nil
	}
	current := vm.get(args[0])
	incoming := vm.get(args[1])
	if array, ok := current.(*conversationTurnstileArray); ok && array != nil {
		removeIndex := -1
		for index := range array.items {
			if !array.has(index) {
				continue
			}
			if err := vm.chargeRuntimeWork(1); err != nil {
				return nil, err
			}
			equal, err := vm.strictEqual(array.items[index], incoming)
			if err != nil {
				return nil, err
			}
			if equal {
				removeIndex = index
				break
			}
		}
		if removeIndex < 0 {
			removeIndex = len(array.items) - 1
		}
		if removeIndex >= 0 {
			if err := vm.chargeRuntimeWork(len(array.items) - removeIndex - 1); err != nil {
				return nil, err
			}
			array.remove(removeIndex)
		}
		return nil, nil
	}
	left, leftOK, err := vm.number(current)
	if err != nil {
		return nil, err
	}
	right, rightOK, err := vm.number(incoming)
	if err != nil {
		return nil, err
	}
	if leftOK && rightOK {
		vm.set(args[0], left-right)
	} else {
		vm.set(args[0], math.NaN())
	}
	return nil, nil
}

func (vm *conversationTurnstileVM) opLessThan(args []any) (any, error) {
	if len(args) < 3 {
		return nil, nil
	}
	less, err := vm.lessThan(vm.get(args[1]), vm.get(args[2]))
	if err != nil {
		return nil, err
	}
	vm.set(args[0], less)
	return nil, nil
}

func (vm *conversationTurnstileVM) opSubroutine(args []any) (any, error) {
	if len(args) < 3 {
		return nil, nil
	}
	destination := args[0]
	returnKey := args[1]
	var captureKeys []any
	captureMode := false
	queueValue := args[2]
	if len(args) > 3 {
		if queue, ok := conversationTurnstileSlice(args[3]); ok {
			captureKeys, _ = conversationTurnstileSlice(args[2])
			queueValue = args[3]
			captureMode = captureKeys != nil && queue != nil
		}
	}
	queue, ok := conversationTurnstileSlice(queueValue)
	if !ok {
		return nil, nil
	}
	callable := newConversationTurnstileCallable(func(callArgs []any) (_ any, err error) {
		if vm.settled {
			return conversationTurnstileUndefined, nil
		}
		previous := vm.get(9)
		vm.set(9, queue)
		defer func() { vm.set(9, previous) }()
		if captureMode {
			for index, key := range captureKeys {
				if index < len(callArgs) {
					vm.set(key, callArgs[index])
				}
			}
		}
		if err = vm.runQueue(); err != nil {
			if fatalErr := conversationTurnstileFatalInstructionError(vm.ctx, err); fatalErr != nil {
				return nil, fatalErr
			}
			return conversationTurnstileErrorString(err), nil
		}
		return vm.get(returnKey), nil
	})
	vm.set(destination, callable)
	return nil, nil
}

func (vm *conversationTurnstileVM) opMultiply(args []any) (any, error) {
	if len(args) < 3 {
		return nil, nil
	}
	left, leftOK, err := vm.number(vm.get(args[1]))
	if err != nil {
		return nil, err
	}
	right, rightOK, err := vm.number(vm.get(args[2]))
	if err != nil {
		return nil, err
	}
	if !leftOK || !rightOK {
		vm.set(args[0], math.NaN())
		return nil, nil
	}
	vm.set(args[0], left*right)
	return nil, nil
}

func (vm *conversationTurnstileVM) opDivide(args []any) (any, error) {
	if len(args) < 3 {
		return nil, nil
	}
	left, leftOK, err := vm.number(vm.get(args[1]))
	if err != nil {
		return nil, err
	}
	right, rightOK, err := vm.number(vm.get(args[2]))
	if err != nil {
		return nil, err
	}
	if !leftOK || !rightOK {
		vm.set(args[0], math.NaN())
		return nil, nil
	}
	if right == 0 {
		vm.set(args[0], float64(0))
	} else {
		vm.set(args[0], left/right)
	}
	return nil, nil
}

func conversationTurnstileNoop([]any) (any, error) {
	return nil, nil
}

func (vm *conversationTurnstileVM) resolve(keys []any) ([]any, error) {
	if err := vm.reserveArrayElements(len(keys), 16); err != nil {
		return nil, err
	}
	values := make([]any, len(keys))
	for index := range keys {
		values[index] = vm.get(keys[index])
		if vm.fatalErr != nil {
			return nil, vm.fatalErr
		}
	}
	return values, nil
}
