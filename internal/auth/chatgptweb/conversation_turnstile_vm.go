package chatgptweb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

func (vm *conversationTurnstileVM) initialize(program []any, requirementsToken string) {
	vm.set(0, newConversationTurnstileCallable(vm.opNestedChallenge))
	vm.set(1, newConversationTurnstileCallable(vm.opXOR))
	vm.set(2, newConversationTurnstileCallable(vm.opSetLiteral))
	vm.set(3, newConversationTurnstileCallable(vm.opResult))
	vm.set(4, newConversationTurnstileCallable(vm.opReject))
	vm.set(5, newConversationTurnstileCallable(vm.opAppend))
	vm.set(6, newConversationTurnstileCallable(vm.opProperty))
	vm.set(7, newConversationTurnstileCallable(vm.opCall))
	vm.set(8, newConversationTurnstileCallable(vm.opCopy))
	vm.set(9, program)
	vm.set(10, conversationTurnstileObjectRef{path: "window"})
	vm.set(11, newConversationTurnstileCallable(vm.opScriptSource))
	vm.set(12, newConversationTurnstileCallable(vm.opProcessMap))
	vm.set(13, newConversationTurnstileCallable(vm.opCallRaw))
	vm.set(14, newConversationTurnstileCallable(vm.opJSONParse))
	vm.set(15, newConversationTurnstileCallable(vm.opJSONStringify))
	vm.set(16, requirementsToken)
	vm.set(17, newConversationTurnstileCallable(vm.opCallResult))
	vm.set(18, newConversationTurnstileCallable(vm.opBase64Decode))
	vm.set(19, newConversationTurnstileCallable(vm.opBase64Encode))
	vm.set(20, newConversationTurnstileCallable(vm.opIfEqual))
	vm.set(21, newConversationTurnstileCallable(vm.opIfElapsed))
	vm.set(22, newConversationTurnstileCallable(vm.opNestedQueue))
	vm.set(23, newConversationTurnstileCallable(vm.opIfDefined))
	vm.set(24, newConversationTurnstileCallable(vm.opBoundProperty))
	vm.set(25, newConversationTurnstileCallable(conversationTurnstileNoop))
	vm.set(26, newConversationTurnstileCallable(conversationTurnstileNoop))
	vm.set(27, newConversationTurnstileCallable(vm.opRemove))
	vm.set(28, newConversationTurnstileCallable(conversationTurnstileNoop))
	vm.set(29, newConversationTurnstileCallable(vm.opLessThan))
	vm.set(30, newConversationTurnstileCallable(vm.opSubroutine))
	vm.set(33, newConversationTurnstileCallable(vm.opMultiply))
	vm.set(34, newConversationTurnstileCallable(vm.opPromiseResolve))
	vm.set(35, newConversationTurnstileCallable(vm.opDivide))
}

func (vm *conversationTurnstileVM) runQueue() error {
	vm.queueDepth++
	defer func() { vm.queueDepth-- }()
	if vm.queueDepth > conversationTurnstileMaxQueueDepth {
		return conversationTurnstileFatalError{message: "conversation turnstile queue depth limit exceeded"}
	}
	for {
		if vm.fatalErr != nil {
			return vm.fatalErr
		}
		if err := vm.ctx.Err(); err != nil {
			return err
		}
		queueValue := vm.get(9)
		if vm.fatalErr != nil {
			return vm.fatalErr
		}
		queue, ok := conversationTurnstileSlice(queueValue)
		if !ok || len(queue) == 0 {
			return nil
		}
		if err := vm.chargeStep(); err != nil {
			return err
		}
		vm.set(9, queue[1:])
		if vm.fatalErr != nil {
			return vm.fatalErr
		}
		instruction, ok := conversationTurnstileSlice(queue[0])
		if !ok {
			return conversationTurnstileTypeError("instruction is not iterable")
		}
		opcode := any(conversationTurnstileUndefined)
		var callArgs []any
		if len(instruction) > 0 {
			opcode = instruction[0]
		}
		if len(instruction) > 1 {
			callArgs = instruction[1:]
		}
		callable, opcodeExists := vm.lookup(opcode)
		if vm.fatalErr != nil {
			return vm.fatalErr
		}
		if vm.compatibilityErrors && !opcodeExists {
			if opcodeNumber, okOpcode := conversationSentinelOpcodeNumber(opcode); okOpcode &&
				conversationSentinelReservedOpcode(opcodeNumber) && !conversationSentinelSupportedOpcode(opcodeNumber) {
				if vm.opcodeSignature == "" {
					signature, signatureErr := conversationSentinelProgramSignature(vm.ctx, vm.program)
					if signatureErr != nil {
						return signatureErr
					}
					vm.opcodeSignature = signature
				}
				return vm.compatibilityError(
					SentinelCompatibilityUnknownOpcode,
					"opcode:"+strconv.FormatInt(opcodeNumber, 10),
					conversationTurnstileTypeError("value is not callable"),
				)
			}
		}
		if _, err := vm.call(callable, callArgs); err != nil {
			if vm.fatalErr != nil {
				return vm.fatalErr
			}
			if ctxErr := vm.ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return err
		}
		if vm.fatalErr != nil {
			return vm.fatalErr
		}
		if vm.deferred {
			return nil
		}
		if vm.fatalErr != nil {
			return vm.fatalErr
		}
		vm.instructionCount++
		if vm.settled {
			return nil
		}
	}
}

func (vm *conversationTurnstileVM) sharedExecutionBudget() *conversationTurnstileExecutionBudget {
	if vm.executionBudget == nil {
		vm.executionBudget = &conversationTurnstileExecutionBudget{maxSteps: defaultConversationTurnstileMaxSteps}
	} else if vm.executionBudget.maxSteps <= 0 {
		vm.executionBudget.maxSteps = defaultConversationTurnstileMaxSteps
	}
	return vm.executionBudget
}

func (vm *conversationTurnstileVM) chargeStep() error {
	if vm.ctx != nil {
		if err := vm.ctx.Err(); err != nil {
			return err
		}
	}
	budget := vm.sharedExecutionBudget()
	budget.steps++
	if budget.steps > budget.maxSteps {
		return conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile VM exceeded %d steps", budget.maxSteps)}
	}
	return nil
}

func (vm *conversationTurnstileVM) get(key any) any {
	value, _ := vm.lookup(key)
	if !vm.compatibilityErrors || vm.fatalErr != nil || vm.missingValues == nil {
		return value
	}
	if missing := vm.missingValues[conversationTurnstileMapKey(key)]; missing != "" {
		vm.fail(vm.compatibilityError(
			SentinelCompatibilityMissingEnvironment,
			missing,
			conversationTurnstileTypeError("missing browser environment property was used"),
		))
	}
	return value
}

func (vm *conversationTurnstileVM) getAllowMissing(key any) any {
	value, _ := vm.lookup(key)
	return value
}

func (vm *conversationTurnstileVM) lookup(key any) (any, bool) {
	mapKey := vm.mapKey(key)
	if vm.fatalErr != nil {
		return conversationTurnstileUndefined, false
	}
	value, exists := vm.values[mapKey]
	if !exists {
		return conversationTurnstileUndefined, false
	}
	return value, true
}

func (vm *conversationTurnstileVM) set(key, value any) {
	mapKey := vm.mapKey(key)
	if vm.fatalErr != nil {
		return
	}
	if vm.values == nil {
		vm.values = make(map[string]any)
	}
	vm.values[mapKey] = value
	if vm.compatibilityErrors && vm.missingValues != nil {
		delete(vm.missingValues, mapKey)
	}
}

func (vm *conversationTurnstileVM) chargeRuntimeWork(size int) error {
	if vm.ctx != nil {
		if err := vm.ctx.Err(); err != nil {
			return err
		}
	}
	budget := vm.sharedExecutionBudget()
	if size < 0 || size > conversationTurnstileMaxRuntimeWork || budget.runtimeWork > conversationTurnstileMaxRuntimeWork-size {
		return conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile runtime work exceeds %d bytes", conversationTurnstileMaxRuntimeWork)}
	}
	budget.runtimeWork += size
	return nil
}

func (vm *conversationTurnstileVM) strictEqual(left, right any) (bool, error) {
	if conversationTurnstileIsString(left) && conversationTurnstileIsString(right) {
		workSize := conversationTurnstileStringStorageSize(left) + conversationTurnstileStringStorageSize(right)
		if err := vm.chargeRuntimeWork(workSize); err != nil {
			return false, err
		}
	}
	return conversationTurnstileStrictEqual(left, right), nil
}

func conversationTurnstileStringStorageSize(value any) int {
	switch typed := value.(type) {
	case string:
		return len(typed)
	case conversationTurnstileJSString:
		return len(typed.units) * 2
	case conversationTurnstileObjectRef:
		return len(typed.path)
	default:
		return 0
	}
}

func (vm *conversationTurnstileVM) fail(err error) {
	if err != nil && vm.fatalErr == nil {
		vm.fatalErr = err
	}
}

func (vm *conversationTurnstileVM) compatibilityError(kind SentinelCompatibilityKind, operation string, err error) error {
	programKind := vm.programKind
	if programKind == "" {
		programKind = SentinelProgramTurnstile
	}
	return &SentinelCompatibilityError{
		Kind:            kind,
		ProgramKind:     programKind,
		OpcodeSignature: vm.opcodeSignature,
		Operation:       strings.TrimSpace(operation),
		Err:             err,
	}
}

func (vm *conversationTurnstileVM) setMissingValue(key any, value string) {
	if value == "" {
		return
	}
	mapKey := conversationTurnstileMapKey(key)
	workSize := len(mapKey) + len(value)
	if err := vm.chargeRuntimeWork(workSize); err != nil {
		vm.fail(err)
		return
	}
	previous := ""
	exists := false
	if vm.missingValues != nil {
		previous, exists = vm.missingValues[mapKey]
	}
	allocationSize := len(value) - len(previous)
	if !exists {
		allocationSize += len(mapKey) + 64
	}
	if allocationSize > 0 {
		if err := vm.reserveRuntimeBytes(allocationSize); err != nil {
			vm.fail(err)
			return
		}
	}
	if vm.missingValues == nil {
		vm.missingValues = make(map[string]string)
	}
	vm.missingValues[mapKey] = value
}

func (vm *conversationTurnstileVM) callReferenced(key any, args []any) (any, error) {
	target := vm.get(key)
	if vm.fatalErr != nil {
		return nil, vm.fatalErr
	}
	if !vm.compatibilityErrors {
		return vm.call(target, args)
	}
	value, err := vm.call(target, args)
	if err == nil {
		return value, err
	}
	var fatal conversationTurnstileFatalError
	if errors.As(err, &fatal) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || vm.ctx.Err() != nil {
		return value, err
	}
	if vm.missingValues != nil {
		if missing := vm.missingValues[conversationTurnstileMapKey(key)]; missing != "" {
			return nil, vm.compatibilityError(SentinelCompatibilityMissingEnvironment, missing, err)
		}
	}
	return value, err
}

func (vm *conversationTurnstileVM) missingPropertyBase(objectKey, object any) (string, bool) {
	if !vm.compatibilityErrors {
		return "", false
	}
	if vm.missingValues != nil {
		if base := vm.missingValues[conversationTurnstileMapKey(objectKey)]; base != "" {
			return base, true
		}
	}
	if objectRef, ok := object.(conversationTurnstileObjectRef); ok && strings.HasPrefix(objectRef.path, "window") {
		return objectRef.path, false
	}
	if browserObject, ok := object.(conversationTurnstileBrowserObject); ok {
		return browserObject.conversationTurnstileBrowserPath(), false
	}
	return "", false
}

func (vm *conversationTurnstileVM) missingPropertyPath(base string, propertyKey any) string {
	if base == "" {
		return ""
	}
	keyText, err := vm.runtimeString(propertyKey)
	if err != nil {
		vm.fail(err)
		return ""
	}
	if keyText == "" {
		return base
	}
	if len(base) > conversationTurnstileMaxValueBytes-len(keyText)-1 {
		vm.fail(conversationTurnstileFatalError{message: "conversation turnstile missing property path exceeds limit"})
		return ""
	}
	return base + "." + keyText
}

func (vm *conversationTurnstileVM) mapKey(value any) string {
	workSize := 1
	allocationSize := 64
	switch typed := value.(type) {
	case string:
		units := conversationTurnstileUTF16Length(typed)
		workSize = len(typed)
		allocationSize = 2 + units*8
	case conversationTurnstileJSString:
		workSize = len(typed.units) * 2
		allocationSize = 2 + len(typed.units)*8
	}
	if err := vm.chargeRuntimeWork(workSize); err != nil {
		vm.fail(err)
		return ""
	}
	if err := vm.reserveRuntimeBytes(allocationSize); err != nil {
		vm.fail(err)
		return ""
	}
	return conversationTurnstileMapKey(value)
}

func (vm *conversationTurnstileVM) reserveRuntimeBytes(size int) error {
	if vm.memoryBudget == nil {
		vm.memoryBudget = &conversationTurnstileMemoryBudget{}
	}
	return vm.memoryBudget.reserve(size)
}

func (vm *conversationTurnstileVM) runtimeString(value any) (string, error) {
	switch typed := value.(type) {
	case string:
		if err := vm.chargeRuntimeWork(len(typed) * 2); err != nil {
			return "", err
		}
		if err := vm.reserveRuntimeBytes(len(typed)); err != nil {
			return "", err
		}
		return typed, nil
	case conversationTurnstileJSString:
		outputSize := conversationTurnstileUTF16UTF8Length(typed.units)
		if err := vm.chargeRuntimeWork(len(typed.units)*2 + outputSize); err != nil {
			return "", err
		}
		if err := vm.reserveRuntimeBytes(outputSize); err != nil {
			return "", err
		}
		return conversationTurnstileStringFromUTF16(typed.units), nil
	}
	if err := vm.chargeRuntimeWork(conversationTurnstileStringStorageSize(value)); err != nil {
		return "", err
	}
	return conversationTurnstileStringLimitedContext(
		vm.ctx,
		value,
		conversationTurnstileMaxValueBytes,
		vm.chargeRuntimeWork,
		vm.reserveRuntimeBytes,
	)
}

func (vm *conversationTurnstileVM) toPropertyKey(value any) (any, error) {
	propertyKey, err := vm.primitiveWithHint(value, true)
	if err != nil {
		return nil, err
	}
	switch propertyKey.(type) {
	case string, conversationTurnstileJSString:
	default:
		converted, err := vm.runtimeString(propertyKey)
		if err != nil {
			return nil, err
		}
		propertyKey = converted
	}
	return propertyKey, nil
}

func (vm *conversationTurnstileVM) propertyKey(value any) (any, string, error) {
	propertyKey, err := vm.toPropertyKey(value)
	if err != nil {
		return nil, "", err
	}
	mapKey := vm.mapKey(propertyKey)
	if vm.fatalErr != nil {
		return nil, "", vm.fatalErr
	}
	return propertyKey, mapKey, nil
}

func (vm *conversationTurnstileVM) runtimeUTF16(value any) ([]uint16, error) {
	if typed, ok := value.(conversationTurnstileJSString); ok {
		if err := vm.chargeRuntimeWork(len(typed.units) * 2); err != nil {
			return nil, err
		}
		return typed.units, nil
	}
	if typed, ok := value.(string); ok {
		if err := vm.chargeRuntimeWork(len(typed)); err != nil {
			return nil, err
		}
		if err := vm.reserveRuntimeBytes(conversationTurnstileUTF16Length(typed) * 2); err != nil {
			return nil, err
		}
		return conversationTurnstileUTF16Units(typed), nil
	}
	converted, err := vm.runtimeString(value)
	if err != nil {
		return nil, err
	}
	if err = vm.reserveRuntimeBytes(conversationTurnstileUTF16Length(converted) * 2); err != nil {
		return nil, err
	}
	return conversationTurnstileUTF16Units(converted), nil
}

func (vm *conversationTurnstileVM) utf16Index(value, search any, start float64) (int, error) {
	valueUnits, err := vm.runtimeUTF16(value)
	if err != nil {
		return -1, err
	}
	searchUnits, err := vm.runtimeUTF16(search)
	if err != nil {
		return -1, err
	}
	if err = vm.reserveRuntimeBytes(len(searchUnits) * 8); err != nil {
		return -1, err
	}
	if err = vm.chargeRuntimeWork((len(valueUnits) + len(searchUnits)) * 2); err != nil {
		return -1, err
	}
	startIndex := 0
	if !math.IsNaN(start) && start > 0 {
		if math.IsInf(start, 1) || start >= float64(len(valueUnits)) {
			startIndex = len(valueUnits)
		} else {
			startIndex = int(math.Trunc(start))
		}
	}
	index := conversationTurnstileUTF16UnitsIndex(valueUnits[startIndex:], searchUnits)
	if index < 0 {
		return -1, nil
	}
	return startIndex + index, nil
}

func (vm *conversationTurnstileVM) number(value any) (float64, bool, error) {
	switch value.(type) {
	case string, conversationTurnstileJSString:
		converted, err := vm.runtimeString(value)
		if err != nil {
			return 0, false, err
		}
		if err = vm.chargeRuntimeWork(len(converted)); err != nil {
			return 0, false, err
		}
		trimmed := strings.TrimSpace(converted)
		parsed, ok := parseConversationTurnstileNumberString(trimmed)
		return parsed, ok, nil
	case conversationTurnstileUndefinedValue, conversationTurnstileExplicitNullValue, nil, json.Number, float64, float32, int, int64, bool:
		parsed, ok := conversationTurnstileNumber(value)
		return parsed, ok, nil
	default:
		switch value.(type) {
		case *conversationTurnstileBoxedPrimitive, *conversationTurnstileOrderedMap, map[string]any:
			primitive, err := vm.primitive(value)
			if err != nil {
				return 0, false, err
			}
			return vm.number(primitive)
		}
		converted, err := vm.runtimeString(value)
		if err != nil {
			return 0, false, err
		}
		if err = vm.chargeRuntimeWork(len(converted)); err != nil {
			return 0, false, err
		}
		parsed, ok := parseConversationTurnstileNumberString(strings.TrimSpace(converted))
		return parsed, ok, nil
	}
}

func (vm *conversationTurnstileVM) primitive(value any) (any, error) {
	return vm.primitiveWithHint(value, false)
}

func (vm *conversationTurnstileVM) primitiveWithHint(value any, stringHint bool) (any, error) {
	if boxed, ok := value.(*conversationTurnstileBoxedPrimitive); ok {
		if boxed == nil {
			return nil, nil
		}
		return boxed.value, nil
	}
	switch value.(type) {
	case conversationTurnstileUndefinedValue, conversationTurnstileExplicitNullValue, nil, json.Number, float64, float32, int, int64, bool, string, conversationTurnstileJSString:
		return value, nil
	case *conversationTurnstileOrderedMap, map[string]any:
		first, second := "valueOf", "toString"
		if stringHint {
			first, second = second, first
		}
		for _, name := range [2]string{first, second} {
			method, exists, defaultObjectPrototype, err := vm.lookupPrimitiveMethod(value, name)
			if err != nil {
				return nil, err
			}
			if !exists {
				if name == "toString" && defaultObjectPrototype {
					return "[object Object]", nil
				}
				continue
			}
			if !conversationTurnstileCallableValue(method) {
				continue
			}
			primitive, err := vm.call(method, nil)
			if err != nil {
				return nil, err
			}
			if conversationTurnstilePrimitive(primitive) {
				return primitive, nil
			}
		}
		return nil, conversationTurnstileTypeError("Cannot convert object to primitive value")
	default:
		return vm.runtimeString(value)
	}
}
