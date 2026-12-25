package chatgptweb

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"
)

func (vm *conversationTurnstileVM) call(target any, args []any) (any, error) {
	if callable, ok := target.(conversationTurnstileCallable); ok && callable.call != nil {
		value, err := callable.invoke(args)
		if _, explicitNull := value.(conversationTurnstileExplicitNullValue); explicitNull {
			return nil, err
		}
		if value == nil {
			value = conversationTurnstileUndefined
		}
		return value, err
	}
	name := ""
	switch typed := target.(type) {
	case conversationTurnstileObjectRef:
		name = typed.path
	default:
		return nil, conversationTurnstileTypeError("value is not callable")
	}
	if value, handled, err := vm.callBrowserObjectRef(name, args); handled {
		return value, err
	}
	switch name {
	case "window.Number":
		if len(args) == 0 {
			return float64(0), nil
		}
		value, numeric, err := vm.number(args[0])
		if err != nil {
			return nil, err
		}
		if !numeric {
			return math.NaN(), nil
		}
		return value, nil
	case "window.Number.isSafeInteger":
		value, numeric := conversationTurnstileNumberPrimitive(conversationTurnstileArgument(args, 0))
		return numeric && !math.IsNaN(value) && !math.IsInf(value, 0) && math.Trunc(value) == value && math.Abs(value) <= 9007199254740991, nil
	case "window.WeakSet":
		return nil, conversationTurnstileTypeError("Constructor WeakSet requires 'new'")
	case "window.Reflect.construct":
		return vm.reflectConstruct(args)
	case "window.String":
		if len(args) == 0 {
			return "", nil
		}
		primitive, err := vm.stringPrimitive(args[0])
		if err != nil {
			return nil, err
		}
		return vm.runtimeString(primitive)
	case "window.Array":
		if len(args) != 1 {
			if err := vm.reserveRuntimeBytes(len(args) * 16); err != nil {
				return nil, err
			}
			return conversationTurnstileArrayValue(args), nil
		}
		if length, numeric := conversationTurnstileNumberPrimitive(args[0]); numeric {
			if math.IsNaN(length) || math.IsInf(length, 0) || length < 0 || length != math.Trunc(length) || length > math.MaxUint32 {
				return nil, conversationTurnstileJSError{name: "RangeError", message: "Invalid array length"}
			}
			if length > float64(conversationTurnstileMaxValueBytes/16) {
				return nil, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile value exceeds %d bytes", conversationTurnstileMaxValueBytes)}
			}
			if err := vm.reserveRuntimeBytes(int(length) * 17); err != nil {
				return nil, err
			}
			items := make([]any, int(length))
			for index := range items {
				items[index] = conversationTurnstileUndefined
			}
			present := make([]bool, len(items))
			return &conversationTurnstileArray{items: items, present: present}, nil
		}
		if err := vm.reserveRuntimeBytes(16); err != nil {
			return nil, err
		}
		return conversationTurnstileArrayValue(args), nil
	case "window.Object":
		return vm.callObjectConstructor(args)
	case "window.Date":
		zone, err := vm.challengeEnvironment.browserTimezone()
		if err != nil {
			return nil, err
		}
		return zone.DateString(vm.now()), nil
	case "window.Date.now":
		return float64(vm.now().UnixMilli()), nil
	case "window.performance.now":
		randomValue, err := randomFloat64(vm.reader)
		if err != nil {
			return nil, err
		}
		elapsed := vm.now().Sub(vm.startedAt)
		if elapsed < 0 {
			elapsed = 0
		}
		return (float64(elapsed.Nanoseconds()) + randomValue) / float64(time.Millisecond), nil
	case "window.Object.create":
		return vm.callObjectCreate(args)
	case "window.Object.keys":
		return vm.callObjectKeys(args)
	case "window.Array.isArray":
		if len(args) == 0 {
			return false, nil
		}
		_, ok := conversationTurnstileSlice(args[0])
		return ok, nil
	case "window.Array.from":
		return vm.arrayFrom(args)
	case "window.Math.abs":
		if len(args) == 0 {
			return math.NaN(), nil
		}
		value, ok, err := vm.number(args[0])
		if err != nil {
			return nil, err
		}
		if !ok {
			return math.NaN(), nil
		}
		return math.Abs(value), nil
	case "window.Math.random":
		return randomFloat64(vm.reader)
	case "window.String.fromCharCode":
		if err := vm.reserveRuntimeBytes(len(args) * 2); err != nil {
			return nil, err
		}
		units := make([]uint16, 0, len(args))
		for _, arg := range args {
			value, _, err := vm.number(arg)
			if err != nil {
				return nil, err
			}
			units = append(units, uint16(int(value)&0xffff))
		}
		return conversationTurnstileJSString{units: units}, nil
	case "window.Reflect.set":
		return vm.callReflectSet(args)
	case "window.Reflect.set.bind":
		return vm.bindFunction(conversationTurnstileObjectRef{path: "window.Reflect.set"}, args)
	default:
		return nil, conversationTurnstileTypeError("value is not callable")
	}
}

func (vm *conversationTurnstileVM) callObjectConstructor(args []any) (any, error) {
	if len(args) == 0 || args[0] == nil || isConversationTurnstileUndefined(args[0]) {
		if err := vm.reserveRuntimeBytes(128); err != nil {
			return nil, err
		}
		return newConversationTurnstileOrderedMap(), nil
	}
	if _, null := args[0].(conversationTurnstileExplicitNullValue); null {
		if err := vm.reserveRuntimeBytes(128); err != nil {
			return nil, err
		}
		return newConversationTurnstileOrderedMap(), nil
	}
	switch args[0].(type) {
	case string, conversationTurnstileJSString, bool, json.Number, float64, float32, int, int64:
		if err := vm.reserveRuntimeBytes(32); err != nil {
			return nil, err
		}
		return &conversationTurnstileBoxedPrimitive{value: args[0]}, nil
	default:
		return args[0], nil
	}
}

func (vm *conversationTurnstileVM) callObjectCreate(args []any) (any, error) {
	// The Sentinel compact dispatcher returns a normal object for a JSON null
	// argument. Preserve that captured SDK behavior rather than native JS.
	var prototype any
	prototypeSet := false
	if len(args) > 0 && args[0] != nil && !isConversationTurnstileUndefined(args[0]) {
		prototype = args[0]
		if _, explicitNull := prototype.(conversationTurnstileExplicitNullValue); explicitNull {
			prototype = nil
		} else if conversationTurnstilePrimitive(prototype) {
			return nil, conversationTurnstileTypeError(fmt.Sprintf("Object prototype may only be an Object or null: %s", conversationTurnstileString(prototype)))
		}
		prototypeSet = true
	}
	if err := vm.reserveRuntimeBytes(128); err != nil {
		return nil, err
	}
	object := newConversationTurnstileOrderedMap()
	object.prototype = prototype
	object.prototypeSet = prototypeSet
	return object, nil
}

func (vm *conversationTurnstileVM) callObjectKeys(args []any) (any, error) {
	if len(args) == 0 {
		return nil, conversationTurnstileTypeError("Cannot convert undefined or null to object")
	}
	switch value := args[0].(type) {
	case conversationTurnstileUndefinedValue, conversationTurnstileExplicitNullValue, nil:
		return nil, conversationTurnstileTypeError("Cannot convert undefined or null to object")
	case conversationTurnstileObjectRef:
		if value.path == "window.localStorage" {
			return vm.localStorageKeyArray()
		}
		if vm.compatibilityHasTarget(value.path) {
			return nil, vm.compatibilityError(SentinelCompatibilityUnsupportedValue, "compatibility_property_enumeration", fmt.Errorf("host enumeration requires SDK"))
		}
		return conversationTurnstileArrayValue(nil), nil
	case string:
		if err := vm.chargeRuntimeWork(len(value)); err != nil {
			return nil, err
		}
		return vm.objectIndexKeys(conversationTurnstileUTF16Length(value))
	case conversationTurnstileJSString:
		if err := vm.chargeRuntimeWork(len(value.units) * 2); err != nil {
			return nil, err
		}
		return vm.objectIndexKeys(len(value.units))
	case *conversationTurnstileArray:
		if value == nil {
			return nil, conversationTurnstileTypeError("Cannot convert undefined or null to object")
		}
		return vm.objectArrayKeys(value)
	case *conversationTurnstileBoxedPrimitive:
		if value != nil && conversationTurnstileIsString(value.value) {
			units, err := vm.runtimeUTF16(value.value)
			if err != nil {
				return nil, err
			}
			return vm.objectIndexKeys(len(units))
		}
		return conversationTurnstileArrayValue(nil), nil
	case []any:
		return vm.objectIndexKeys(len(value))
	case []string:
		return vm.objectIndexKeys(len(value))
	case *conversationTurnstileOrderedMap:
		keys, err := value.jsKeys(vm.ctx, vm.reserveRuntimeBytes, vm.chargeRuntimeWork)
		if err != nil {
			return nil, err
		}
		if err = vm.reserveRuntimeBytes(len(keys) * 16); err != nil {
			return nil, err
		}
		return conversationTurnstileArrayValue(keys), nil
	case *conversationTurnstileProcessMapRef:
		return conversationTurnstileArrayValue(nil), nil
	case map[string]any:
		keys := make([]string, 0, len(value))
		for key := range value {
			keys = append(keys, key)
		}
		conversationTurnstileSortStringKeys(keys)
		if err := vm.reserveRuntimeBytes(len(keys) * 16); err != nil {
			return nil, err
		}
		return conversationTurnstileStrings(keys), nil
	}
	return conversationTurnstileArrayValue(nil), nil
}

func (vm *conversationTurnstileVM) callReflectSet(args []any) (any, error) {
	if len(args) < 3 {
		return false, nil
	}
	if len(args) > 3 && !conversationTurnstileStrictEqual(args[0], args[3]) {
		if conversationTurnstilePrimitive(args[3]) {
			return false, nil
		}
		switch args[0].(type) {
		case *conversationTurnstileOrderedMap, map[string]any:
			return vm.call(conversationTurnstileObjectRef{path: "window.Reflect.set"}, []any{args[3], args[1], args[2]})
		default:
			return nil, vm.compatibilityError(SentinelCompatibilityUnsupportedValue, "Reflect.set.receiver", fmt.Errorf("host property receiver requires SDK"))
		}
	}
	switch object := args[0].(type) {
	case *conversationTurnstileOrderedMap:
		propertyKey, mapKey, err := vm.propertyKey(args[1])
		if err != nil {
			return nil, err
		}
		object.setWithMapKey(propertyKey, mapKey, args[2])
		return true, nil
	case map[string]any:
		propertyKey, err := vm.toPropertyKey(args[1])
		if err != nil {
			return nil, err
		}
		key, err := vm.runtimeString(propertyKey)
		if err != nil {
			return nil, err
		}
		object[key] = args[2]
		return true, nil
	case conversationTurnstileObjectRef:
		return vm.reflectSetObjectRefProperty(object, args[1], args[2])
	}
	return false, nil
}

func (vm *conversationTurnstileVM) reflectSetObjectRefProperty(object conversationTurnstileObjectRef, key, value any) (bool, error) {
	if object.path != "window" {
		return false, nil
	}
	propertyKey, err := vm.toPropertyKey(key)
	if err != nil {
		return false, err
	}
	keyText, err := vm.runtimeString(propertyKey)
	if err != nil {
		return false, err
	}
	if !conversationTurnstileWritableWindowState(keyText) {
		return vm.setCompatibilityWindowProperty(keyText, value)
	}
	path := object.path + "." + keyText
	if _, exists := vm.environment[path]; !exists {
		if err = vm.reserveRuntimeBytes(len(path) + 64); err != nil {
			return false, err
		}
	}
	vm.environment[path] = value
	return true, nil
}

func conversationTurnstileWritableWindowState(key string) bool {
	switch key {
	case "__oai_so_owner", "__oai_so_uk", "__oai_so_uin", "__oai_so_ui",
		"__oai_so_h", "__oai_so_hi", "__oai_so_hp", "__oai_so_hw", "__oai_so_hpm",
		"__oai_so_bc", "__oai_so_bm", "__oai_so_cn", "__oai_so_cs", "__oai_so_cs2",
		"__oai_so_fn", "__oai_so_fs", "__oai_so_fs2", "__oai_so_hc", "__oai_so_ht",
		"__oai_so_i", "__oai_so_in", "__oai_so_ink", "__oai_so_k", "__oai_so_kp",
		"__oai_so_lx", "__oai_so_ly", "__oai_so_m", "__oai_so_p", "__oai_so_pc", "__oai_so_pm",
		"__oai_so_s", "__oai_so_sn", "__oai_so_sp", "__oai_so_spt", "__oai_so_ss", "__oai_so_ss2",
		"__oai_so_st", "__oai_so_sw", "__oai_so_sx0", "__oai_so_sy0", "__oai_so_t0",
		"__oai_so_wb", "__oai_so_wd", "__oai_so_we", "__oai_so_wl":
		return true
	default:
		return false
	}
}

func (vm *conversationTurnstileVM) stringPrimitive(value any) (any, error) {
	return vm.primitiveWithHint(value, true)
}

func (vm *conversationTurnstileVM) lookupPrimitiveMethod(value any, name string) (any, bool, bool, error) {
	visited := make(map[*conversationTurnstileOrderedMap]struct{})
	depth := 0
	for {
		switch object := value.(type) {
		case *conversationTurnstileOrderedMap:
			if object == nil {
				return nil, false, false, nil
			}
			depth++
			if depth > conversationTurnstileMaxPrototypeDepth {
				return nil, false, false, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile prototype chain exceeds %d objects", conversationTurnstileMaxPrototypeDepth)}
			}
			if err := vm.chargeRuntimeWork(1); err != nil {
				return nil, false, false, err
			}
			if _, seen := visited[object]; seen {
				return nil, false, false, conversationTurnstileTypeError("Cannot convert object to primitive value")
			}
			visited[object] = struct{}{}
			if method, exists := object.get(name); exists {
				return method, true, false, nil
			}
			if !object.prototypeSet {
				return nil, false, true, nil
			}
			if object.prototype == nil {
				return nil, false, false, nil
			}
			value = object.prototype
		case map[string]any:
			method, exists := object[name]
			return method, exists, !exists, nil
		default:
			method, err := vm.property(value, name)
			if err != nil {
				return nil, false, false, err
			}
			return method, !isConversationTurnstileUndefined(method), false, nil
		}
	}
}

func conversationTurnstilePrimitive(value any) bool {
	switch value.(type) {
	case nil, conversationTurnstileUndefinedValue, conversationTurnstileExplicitNullValue,
		json.Number, float64, float32, int, int64, bool, string, conversationTurnstileJSString:
		return true
	default:
		return false
	}
}

func conversationTurnstileCallableValue(value any) bool {
	if callable, ok := value.(conversationTurnstileCallable); ok {
		return callable.call != nil
	}
	objectRef, ok := value.(conversationTurnstileObjectRef)
	return ok && conversationTurnstileCallableObjectPath(objectRef.path)
}

func (vm *conversationTurnstileVM) arrayFrom(args []any) (any, error) {
	if len(args) == 0 || isConversationTurnstileUndefined(args[0]) {
		return nil, conversationTurnstileTypeError("undefined is not iterable (cannot read property Symbol(Symbol.iterator))")
	}
	if args[0] == nil {
		return nil, conversationTurnstileTypeError("object null is not iterable (cannot read property Symbol(Symbol.iterator))")
	}
	if _, explicitNull := args[0].(conversationTurnstileExplicitNullValue); explicitNull {
		return nil, conversationTurnstileTypeError("object null is not iterable (cannot read property Symbol(Symbol.iterator))")
	}
	mapFn := any(conversationTurnstileUndefined)
	if len(args) > 1 {
		mapFn = args[1]
		if !isConversationTurnstileUndefined(mapFn) && !conversationTurnstileCallableValue(mapFn) {
			return nil, conversationTurnstileTypeError(fmt.Sprintf("%s is not a function", conversationTurnstileString(mapFn)))
		}
	}
	items, err := vm.arrayFromItems(args[0])
	if err != nil {
		return nil, err
	}
	if err = vm.reserveArrayElements(len(items), 16); err != nil {
		return nil, err
	}
	if !isConversationTurnstileUndefined(mapFn) {
		for index := range items {
			items[index], err = vm.call(mapFn, []any{items[index], index})
			if err != nil {
				return nil, err
			}
		}
	}
	return conversationTurnstileArrayValue(items), nil
}

func (vm *conversationTurnstileVM) reserveArrayElements(count, bytesPerElement int) error {
	if count < 0 || count > conversationTurnstileMaxValueBytes/16 {
		return conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile value exceeds %d bytes", conversationTurnstileMaxValueBytes)}
	}
	if err := vm.chargeRuntimeWork(count); err != nil {
		return err
	}
	return vm.reserveRuntimeBytes(count * bytesPerElement)
}

func (vm *conversationTurnstileVM) arrayFromItems(source any) ([]any, error) {
	if conversationTurnstileIsString(source) {
		units, err := vm.runtimeUTF16(source)
		if err != nil {
			return nil, err
		}
		if err = vm.reserveArrayElements(len(units), 40); err != nil {
			return nil, err
		}
		items := make([]any, 0, len(units))
		for index := 0; index < len(units); {
			if index&255 == 0 && vm.ctx != nil {
				if err = vm.ctx.Err(); err != nil {
					return nil, err
				}
			}
			start := index
			index++
			if units[start] >= 0xd800 && units[start] <= 0xdbff && index < len(units) && units[index] >= 0xdc00 && units[index] <= 0xdfff {
				index++
			}
			items = append(items, conversationTurnstileJSString{units: units[start:index]})
		}
		return items, nil
	}
	if array, ok := source.(*conversationTurnstileArray); ok && array != nil {
		if err := vm.reserveArrayElements(len(array.items), 16); err != nil {
			return nil, err
		}
		items := make([]any, len(array.items))
		for index := range items {
			if index&255 == 0 && vm.ctx != nil {
				if err := vm.ctx.Err(); err != nil {
					return nil, err
				}
			}
			items[index] = conversationTurnstileUndefined
			if array.has(index) {
				items[index] = array.items[index]
			}
		}
		return items, nil
	}
	if values, ok := conversationTurnstileSlice(source); ok {
		if err := vm.reserveArrayElements(len(values), 16); err != nil {
			return nil, err
		}
		return append([]any(nil), values...), nil
	}
	lengthValue, err := vm.property(source, "length")
	if err != nil {
		return nil, err
	}
	lengthNumber, _, err := vm.number(lengthValue)
	if err != nil {
		return nil, err
	}
	length := conversationTurnstileToLength(lengthNumber)
	if length > uint64(conversationTurnstileMaxValueBytes/16) {
		return nil, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile value exceeds %d bytes", conversationTurnstileMaxValueBytes)}
	}
	if err = vm.reserveArrayElements(int(length), 16); err != nil {
		return nil, err
	}
	items := make([]any, int(length))
	for index := range items {
		items[index], err = vm.property(source, strconv.Itoa(index))
		if err != nil {
			return nil, err
		}
	}
	return items, nil
}

func conversationTurnstileToLength(value float64) uint64 {
	if math.IsNaN(value) || value <= 0 {
		return 0
	}
	const maxSafeInteger = uint64(1<<53 - 1)
	if math.IsInf(value, 1) || value >= float64(maxSafeInteger) {
		return maxSafeInteger
	}
	return uint64(math.Floor(value))
}

func (vm *conversationTurnstileVM) localStorageKeyArray() (any, error) {
	if len(vm.localStorageKeys) > conversationTurnstileMaxValueBytes/16 {
		return nil, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile localStorage keys exceed %d bytes", conversationTurnstileMaxValueBytes)}
	}
	totalBytes := len(vm.localStorageKeys) * 16
	for index, key := range vm.localStorageKeys {
		if index&255 == 0 && vm.ctx != nil {
			if err := vm.ctx.Err(); err != nil {
				return nil, err
			}
		}
		if len(key) > conversationTurnstileMaxValueBytes-totalBytes {
			return nil, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile localStorage keys exceed %d bytes", conversationTurnstileMaxValueBytes)}
		}
		totalBytes += len(key)
		if err := vm.chargeRuntimeWork(len(key)); err != nil {
			return nil, err
		}
	}
	if err := vm.reserveRuntimeBytes(totalBytes); err != nil {
		return nil, err
	}
	items := make([]any, len(vm.localStorageKeys))
	for index, key := range vm.localStorageKeys {
		items[index] = key
	}
	return &conversationTurnstileArray{items: items}, nil
}

func (vm *conversationTurnstileVM) objectIndexKeys(length int) (any, error) {
	if length <= 0 {
		return conversationTurnstileArrayValue(nil), nil
	}
	maxKeyBytes := len(strconv.Itoa(length - 1))
	if length > conversationTurnstileMaxValueBytes/(16+maxKeyBytes) {
		return nil, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile object keys exceed %d bytes", conversationTurnstileMaxValueBytes)}
	}
	if err := vm.reserveRuntimeBytes(length * (16 + maxKeyBytes)); err != nil {
		return nil, err
	}
	keys := make([]any, length)
	for index := range keys {
		if index&255 == 0 && vm.ctx != nil {
			if err := vm.ctx.Err(); err != nil {
				return nil, err
			}
		}
		keys[index] = strconv.Itoa(index)
	}
	return &conversationTurnstileArray{items: keys}, nil
}

func (vm *conversationTurnstileVM) objectArrayKeys(array *conversationTurnstileArray) (any, error) {
	if array == nil || len(array.items) == 0 {
		return conversationTurnstileArrayValue(nil), nil
	}
	if array.present == nil {
		return vm.objectIndexKeys(len(array.items))
	}
	count := 0
	for _, present := range array.present {
		if present {
			count++
		}
	}
	maxKeyBytes := len(strconv.Itoa(len(array.items) - 1))
	if err := vm.reserveRuntimeBytes(count * (16 + maxKeyBytes)); err != nil {
		return nil, err
	}
	keys := make([]any, 0, count)
	for index := range array.items {
		if index&255 == 0 && vm.ctx != nil {
			if err := vm.ctx.Err(); err != nil {
				return nil, err
			}
		}
		if array.has(index) {
			keys = append(keys, strconv.Itoa(index))
		}
	}
	return &conversationTurnstileArray{items: keys}, nil
}

func (vm *conversationTurnstileVM) bindProperty(object, key any) (any, error) {
	propertyKey, err := vm.toPropertyKey(key)
	if err != nil {
		return conversationTurnstileUndefined, err
	}
	return vm.bindPropertyWithKey(object, propertyKey)
}

func (vm *conversationTurnstileVM) bindPropertyWithKey(object, propertyKey any) (any, error) {
	keyText, err := vm.runtimeString(propertyKey)
	if err != nil {
		return conversationTurnstileUndefined, err
	}
	if processMap, ok := object.(*conversationTurnstileProcessMapRef); ok {
		return vm.requireSupportedBoundProperty(object, keyText, processMap.method(keyText))
	}
	switch typed := object.(type) {
	case string, conversationTurnstileJSString:
		value, bindErr := vm.bindStringProperty(typed, keyText)
		if bindErr != nil {
			return conversationTurnstileUndefined, bindErr
		}
		return vm.requireSupportedBoundProperty(object, keyText, value)
	case *conversationTurnstileArray:
		value, bindErr := vm.bindArrayProperty(typed, keyText)
		if bindErr != nil {
			return conversationTurnstileUndefined, bindErr
		}
		return vm.requireSupportedBoundProperty(object, keyText, value)
	}
	value, err := vm.propertyWithKey(object, propertyKey)
	if err != nil {
		return conversationTurnstileUndefined, err
	}
	return vm.requireSupportedBoundProperty(object, keyText, value)
}

func (vm *conversationTurnstileVM) bindArrayProperty(array *conversationTurnstileArray, keyText string) (any, error) {
	switch keyText {
	case "pop":
		return newConversationTurnstileCallable(func([]any) (any, error) {
			return array.pop(), nil
		}), nil
	default:
		return vm.property(array, keyText)
	}
}

func (vm *conversationTurnstileVM) requireSupportedBoundProperty(object any, keyText string, value any) (any, error) {
	if !vm.compatibilityErrors || !isConversationTurnstileUndefined(value) {
		return value, nil
	}
	receiver := conversationTurnstileBuiltinReceiverName(object)
	if receiver == "" {
		return value, nil
	}
	return conversationTurnstileUndefined, vm.compatibilityError(
		SentinelCompatibilityUnsupportedValue,
		receiver+"."+keyText,
		conversationTurnstileTypeError(receiver+" property is not implemented by the Go VM"),
	)
}

func conversationTurnstileBuiltinReceiverName(value any) string {
	switch typed := value.(type) {
	case string, conversationTurnstileJSString:
		return "String"
	case *conversationTurnstileArray, []any:
		return "Array"
	case *conversationTurnstileProcessMapRef:
		return "Map"
	case *conversationTurnstileLocationRef:
		return "Location"
	case *conversationTurnstileBoxedPrimitive:
		if typed != nil {
			return conversationTurnstileBuiltinReceiverName(typed.value)
		}
	}
	return ""
}
