package chatgptweb

import (
	"fmt"
	"math"
	"strings"
)

func (vm *conversationTurnstileVM) bindStringProperty(value any, keyText string) (any, error) {
	switch keyText {
	case "toString":
		return newConversationTurnstileCallable(func([]any) (any, error) { return value, nil }), nil
	case "split":
		return newConversationTurnstileCallable(func(args []any) (any, error) {
			return vm.splitString(value, args)
		}), nil
	case "charCodeAt":
		return newConversationTurnstileCallable(func(args []any) (any, error) {
			indexValue := float64(0)
			if len(args) > 0 {
				if parsed, ok, err := vm.number(args[0]); err != nil {
					return nil, err
				} else if ok {
					indexValue = conversationTurnstileToIntegerOrInfinity(parsed)
				}
			}
			length := 0
			if text, ok := value.(string); ok {
				if err := vm.chargeRuntimeWork(len(text)); err != nil {
					return nil, err
				}
				length = conversationTurnstileUTF16Length(text)
			} else if text, ok := value.(conversationTurnstileJSString); ok {
				length = len(text.units)
			}
			if indexValue < 0 || math.IsInf(indexValue, 0) || indexValue >= float64(length) {
				return math.NaN(), nil
			}
			index := int(indexValue)
			unit, ok := conversationTurnstileUTF16CodeUnitAt(value, index)
			if !ok {
				return math.NaN(), nil
			}
			return int(unit), nil
		}), nil
	case "indexOf":
		return newConversationTurnstileCallable(func(args []any) (any, error) {
			search := any(conversationTurnstileUndefined)
			if len(args) > 0 {
				search = args[0]
			}
			start := float64(0)
			if len(args) > 1 {
				parsed, ok, err := vm.number(args[1])
				if err != nil {
					return nil, err
				}
				if ok {
					start = parsed
				}
			}
			return vm.utf16Index(value, search, start)
		}), nil
	case "search":
		return newConversationTurnstileCallable(func(args []any) (any, error) {
			pattern := any("")
			if len(args) > 0 && !isConversationTurnstileUndefined(args[0]) {
				pattern = args[0]
			}
			matcher, err := vm.compileRegexp(pattern)
			if err != nil {
				return nil, err
			}
			text, err := vm.runtimeString(value)
			if err != nil {
				return nil, err
			}
			match, err := vm.regexpMatchIndices(matcher, text, false)
			if err != nil {
				return nil, err
			}
			if match == nil {
				return -1, nil
			}
			return conversationTurnstileUTF16Length(text[:match[0]]), nil
		}), nil
	case "match":
		return newConversationTurnstileCallable(func(args []any) (any, error) {
			pattern := any("")
			if len(args) > 0 && !isConversationTurnstileUndefined(args[0]) {
				pattern = args[0]
			}
			matcher, err := vm.compileRegexp(pattern)
			if err != nil {
				return nil, err
			}
			text, err := vm.runtimeString(value)
			if err != nil {
				return nil, err
			}
			indices, err := vm.regexpMatchIndices(matcher, text, true)
			if err != nil {
				return nil, err
			}
			if indices == nil {
				return conversationTurnstileExplicitNull, nil
			}
			if err = vm.reserveRuntimeBytes(64 + len(indices)/2*16); err != nil {
				return nil, err
			}
			matches := make([]any, len(indices)/2)
			for index := range matches {
				start, end := indices[index*2], indices[index*2+1]
				if start >= 0 && end >= start {
					matches[index] = text[start:end]
				} else {
					matches[index] = conversationTurnstileUndefined
				}
			}
			return &conversationTurnstileArray{items: matches}, nil
		}), nil
	}
	return vm.property(value, keyText)
}

func (vm *conversationTurnstileVM) splitString(value any, args []any) (any, error) {
	limit := uint32(math.MaxUint32)
	if len(args) > 1 && !isConversationTurnstileUndefined(args[1]) {
		parsed, _, err := vm.number(args[1])
		if err != nil {
			return nil, err
		}
		limit = conversationTurnstileToUint32(parsed)
	}
	if limit == 0 {
		return conversationTurnstileArrayValue(nil), nil
	}
	if len(args) == 0 || isConversationTurnstileUndefined(args[0]) {
		if err := vm.reserveArrayElements(1, 16); err != nil {
			return nil, err
		}
		return conversationTurnstileArrayValue([]any{value}), nil
	}

	valueUnits, err := vm.runtimeUTF16(value)
	if err != nil {
		return nil, err
	}
	separatorUnits, err := vm.runtimeUTF16(args[0])
	if err != nil {
		return nil, err
	}
	if len(separatorUnits) == 0 {
		count := len(valueUnits)
		if uint64(limit) < uint64(count) {
			count = int(limit)
		}
		if err = vm.reserveArrayElements(count, 40); err != nil {
			return nil, err
		}
		items := make([]any, count)
		for index := range items {
			if index&255 == 0 && vm.ctx != nil {
				if err = vm.ctx.Err(); err != nil {
					return nil, err
				}
			}
			items[index] = conversationTurnstileJSString{units: valueUnits[index : index+1]}
		}
		return &conversationTurnstileArray{items: items}, nil
	}

	prefixBytes := len(separatorUnits) * 8
	if err = vm.reserveRuntimeBytes(prefixBytes); err != nil {
		return nil, err
	}
	prefix := make([]int, len(separatorUnits))
	if err = vm.chargeRuntimeWork((len(valueUnits) + len(separatorUnits)) * 4); err != nil {
		return nil, err
	}
	for index, matched := 1, 0; index < len(separatorUnits); index++ {
		for matched > 0 && separatorUnits[index] != separatorUnits[matched] {
			matched = prefix[matched-1]
		}
		if separatorUnits[index] == separatorUnits[matched] {
			matched++
		}
		prefix[index] = matched
	}

	resultLimit := len(valueUnits) + 1
	if uint64(limit) < uint64(resultLimit) {
		resultLimit = int(limit)
	}
	resultCount, err := vm.countStringSplitResults(valueUnits, separatorUnits, prefix, resultLimit)
	if err != nil {
		return nil, err
	}
	if err = vm.reserveArrayElements(resultCount, 40); err != nil {
		return nil, err
	}
	items := make([]any, 0, resultCount)
	start, matched := 0, 0
	for index, unit := range valueUnits {
		if index&255 == 0 && vm.ctx != nil {
			if err = vm.ctx.Err(); err != nil {
				return nil, err
			}
		}
		for matched > 0 && unit != separatorUnits[matched] {
			matched = prefix[matched-1]
		}
		if unit == separatorUnits[matched] {
			matched++
		}
		if matched != len(separatorUnits) {
			continue
		}
		matchStart := index + 1 - len(separatorUnits)
		items = append(items, conversationTurnstileJSString{units: valueUnits[start:matchStart]})
		start = index + 1
		matched = 0
		if len(items) == resultLimit {
			return &conversationTurnstileArray{items: items}, nil
		}
	}
	items = append(items, conversationTurnstileJSString{units: valueUnits[start:]})
	return &conversationTurnstileArray{items: items}, nil
}

func (vm *conversationTurnstileVM) countStringSplitResults(valueUnits, separatorUnits []uint16, prefix []int, limit int) (int, error) {
	matched := 0
	results := 1
	for index, unit := range valueUnits {
		if index&255 == 0 && vm.ctx != nil {
			if err := vm.ctx.Err(); err != nil {
				return 0, err
			}
		}
		for matched > 0 && unit != separatorUnits[matched] {
			matched = prefix[matched-1]
		}
		if unit == separatorUnits[matched] {
			matched++
		}
		if matched != len(separatorUnits) {
			continue
		}
		if results == limit {
			return results, nil
		}
		results++
		matched = 0
	}
	return results, nil
}

func (processMap *conversationTurnstileProcessMapRef) method(name string) any {
	if processMap == nil || processMap.vm == nil {
		return nil
	}
	vm := processMap.vm
	switch name {
	case "size":
		return len(vm.values)
	case "get":
		return newConversationTurnstileCallable(func(args []any) (any, error) {
			return vm.get(conversationTurnstileArgument(args, 0)), nil
		})
	case "set":
		return newConversationTurnstileCallable(func(args []any) (any, error) {
			vm.set(conversationTurnstileArgument(args, 0), conversationTurnstileArgument(args, 1))
			return processMap, nil
		})
	case "has":
		return newConversationTurnstileCallable(func(args []any) (any, error) {
			key := vm.mapKey(conversationTurnstileArgument(args, 0))
			if vm.fatalErr != nil {
				return nil, vm.fatalErr
			}
			_, exists := vm.values[key]
			return exists, nil
		})
	case "delete":
		return newConversationTurnstileCallable(func(args []any) (any, error) {
			key := vm.mapKey(conversationTurnstileArgument(args, 0))
			if vm.fatalErr != nil {
				return nil, vm.fatalErr
			}
			_, exists := vm.values[key]
			delete(vm.values, key)
			if vm.compatibilityErrors {
				delete(vm.missingValues, key)
			}
			return exists, nil
		})
	case "clear":
		return newConversationTurnstileCallable(func([]any) (any, error) {
			vm.values = make(map[string]any)
			if vm.compatibilityErrors {
				clear(vm.missingValues)
			}
			return nil, nil
		})
	}
	return conversationTurnstileUndefined
}

func conversationTurnstileArgument(args []any, index int) any {
	if index >= 0 && index < len(args) {
		return args[index]
	}
	return conversationTurnstileUndefined
}

func (vm *conversationTurnstileVM) property(object, key any) (any, error) {
	propertyKey, err := vm.toPropertyKey(key)
	if err != nil {
		return conversationTurnstileUndefined, err
	}
	return vm.propertyWithKey(object, propertyKey)
}

func (vm *conversationTurnstileVM) propertyWithKey(object, propertyKey any) (any, error) {
	switch object.(type) {
	case nil, conversationTurnstileExplicitNullValue:
		keyText, err := vm.runtimeString(propertyKey)
		if err != nil {
			return conversationTurnstileUndefined, err
		}
		return conversationTurnstileUndefined, conversationTurnstileTypeError(fmt.Sprintf("Cannot read properties of null (reading '%s')", keyText))
	case conversationTurnstileUndefinedValue:
		keyText, err := vm.runtimeString(propertyKey)
		if err != nil {
			return conversationTurnstileUndefined, err
		}
		return conversationTurnstileUndefined, conversationTurnstileTypeError(fmt.Sprintf("Cannot read properties of undefined (reading '%s')", keyText))
	}
	switch value := object.(type) {
	case *conversationTurnstileOrderedMap:
		if value == nil {
			return conversationTurnstileUndefined, nil
		}
		mapKey := vm.mapKey(propertyKey)
		if vm.fatalErr != nil {
			return conversationTurnstileUndefined, vm.fatalErr
		}
		visited := make(map[*conversationTurnstileOrderedMap]struct{})
		for depth := 1; ; depth++ {
			if depth > conversationTurnstileMaxPrototypeDepth {
				return conversationTurnstileUndefined, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile prototype chain exceeds %d objects", conversationTurnstileMaxPrototypeDepth)}
			}
			if err := vm.chargeRuntimeWork(1); err != nil {
				return conversationTurnstileUndefined, err
			}
			if _, seen := visited[value]; seen {
				return conversationTurnstileUndefined, conversationTurnstileTypeError("cyclic object prototype chain")
			}
			visited[value] = struct{}{}
			if item, exists := value.values[mapKey]; exists {
				return item, nil
			}
			if !value.prototypeSet || value.prototype == nil {
				return conversationTurnstileUndefined, nil
			}
			next, ok := value.prototype.(*conversationTurnstileOrderedMap)
			if !ok {
				return vm.propertyWithKey(value.prototype, propertyKey)
			}
			if next == nil {
				return conversationTurnstileUndefined, nil
			}
			value = next
		}
	}
	keyText, err := vm.runtimeString(propertyKey)
	if err != nil {
		return conversationTurnstileUndefined, err
	}
	switch value := object.(type) {
	case conversationTurnstileCallable:
		if keyText == "bind" {
			return vm.browserCallable(func(args []any) (any, error) { return vm.bindFunction(value, args) })
		}
	case *conversationTurnstileWeakSet:
		return vm.weakSetProperty(value, keyText)
	case conversationTurnstileObjectRef:
		path := value.path + "." + keyText
		if err := vm.chargeRuntimeWork(len(value.path) + len(keyText)); err != nil {
			return conversationTurnstileUndefined, err
		}
		if err := vm.reserveRuntimeBytes(len(path)); err != nil {
			return conversationTurnstileUndefined, err
		}
		if browserValue, handled, browserErr := vm.browserObjectRefProperty(value.path, keyText); handled {
			return browserValue, browserErr
		}
		if environmentValue, exists := vm.environment[path]; exists {
			if _, extended := vm.challengeEnvironment.Compatibility.Property(path); extended {
				vm.markCompatibilityUsed()
			}
			return environmentValue, nil
		}
		if conversationTurnstileNativeObjectPath(path) {
			return conversationTurnstileObjectRef{path: path}, nil
		}
		prefix := path + "."
		for environmentPath := range vm.environment {
			if strings.HasPrefix(environmentPath, prefix) {
				return conversationTurnstileObjectRef{path: path}, nil
			}
		}
		return conversationTurnstileUndefined, nil
	case *conversationTurnstileProcessMapRef:
		return value.method(keyText), nil
	case map[string]any:
		item, exists := value[keyText]
		if !exists {
			return conversationTurnstileUndefined, nil
		}
		return item, nil
	case *conversationTurnstileLocationRef:
		if value == nil {
			return conversationTurnstileUndefined, nil
		}
		switch keyText {
		case "href":
			return value.href, nil
		case "origin":
			return value.origin, nil
		case "pathname":
			return value.pathname, nil
		case "search":
			return value.search, nil
		case "toString":
			return newConversationTurnstileCallable(func([]any) (any, error) { return value.href, nil }), nil
		}
	case *conversationTurnstileArray:
		if value == nil {
			return conversationTurnstileUndefined, nil
		}
		if keyText == "length" {
			return len(value.items), nil
		}
		index, validIndex := conversationTurnstileArrayIndexKey(keyText)
		if validIndex && value.has(int(index)) {
			return value.items[int(index)], nil
		}
	case []any:
		if keyText == "length" {
			return len(value), nil
		}
		index, validIndex := conversationTurnstileArrayIndexKey(keyText)
		if validIndex && uint64(index) < uint64(len(value)) {
			return value[int(index)], nil
		}
	case *conversationTurnstileBoxedPrimitive:
		if value == nil {
			return conversationTurnstileUndefined, nil
		}
		switch keyText {
		case "toString":
			return newConversationTurnstileCallable(func([]any) (any, error) {
				return vm.runtimeString(value.value)
			}), nil
		case "valueOf":
			return newConversationTurnstileCallable(func([]any) (any, error) { return value.value, nil }), nil
		}
		if conversationTurnstileIsString(value.value) {
			return vm.propertyWithKey(value.value, propertyKey)
		}
	case string:
		if keyText == "length" {
			if err := vm.chargeRuntimeWork(len(value)); err != nil {
				return conversationTurnstileUndefined, err
			}
			return conversationTurnstileUTF16Length(value), nil
		}
		if index, validIndex := conversationTurnstileArrayIndexKey(keyText); validIndex {
			if err := vm.chargeRuntimeWork(len(value)); err != nil {
				return conversationTurnstileUndefined, err
			}
			if unit, ok := conversationTurnstileUTF16CodeUnitAt(value, int(index)); ok {
				return conversationTurnstileJSString{units: []uint16{unit}}, nil
			}
		}
	case conversationTurnstileJSString:
		if keyText == "length" {
			return len(value.units), nil
		}
		if index, validIndex := conversationTurnstileArrayIndexKey(keyText); validIndex && uint64(index) < uint64(len(value.units)) {
			return conversationTurnstileJSString{units: []uint16{value.units[int(index)]}}, nil
		}
	}
	if browserValue, handled, browserErr := vm.browserProperty(object, keyText); handled {
		return browserValue, browserErr
	}
	return conversationTurnstileUndefined, nil
}
