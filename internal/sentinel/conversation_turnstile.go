package sentinel

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
)

const (
	defaultConversationTurnstileMaxSteps   = 20_000
	conversationTurnstileMaxBytes          = 4 << 20
	conversationTurnstileMaxQueueDepth     = 64
	conversationTurnstileMaxValueBytes     = 8 << 20
	conversationTurnstileMaxRuntimeBytes   = 32 << 20
	conversationTurnstileMaxJSONDepth      = 128
	conversationTurnstileMaxJSONNodes      = 131_072
	conversationTurnstileMaxRegexpBytes    = 64 << 10
	conversationTurnstileRegexpAnalysisMax = conversationTurnstileMaxRegexpBytes * 8
	conversationTurnstileMaxRuntimeWork    = 64 << 20
	conversationTurnstileMaxPrototypeDepth = 256
)

var conversationTurnstileLocalStorageKeys = []string{
	"STATSIG_LOCAL_STORAGE_INTERNAL_STORE_V4",
	"STATSIG_LOCAL_STORAGE_STABLE_ID",
	"client-correlated-secret",
	"oai/apps/capExpiresAt",
	"oai-did",
	"STATSIG_LOCAL_STORAGE_LOGGING_REQUEST",
	"UiState.isNavigationCollapsed.1",
}

type conversationTurnstileUndefinedValue struct{}

type conversationTurnstileExplicitNullValue struct{}

var conversationTurnstileUndefined = conversationTurnstileUndefinedValue{}
var conversationTurnstileExplicitNull = conversationTurnstileExplicitNullValue{}

type conversationTurnstileCallable struct {
	identity  *struct{ marker byte }
	call      func([]any) (any, error)
	bindDepth int
}

func newConversationTurnstileCallable(call func([]any) (any, error)) conversationTurnstileCallable {
	return conversationTurnstileCallable{identity: &struct{ marker byte }{}, call: call}
}

func (callable conversationTurnstileCallable) invoke(args []any) (any, error) {
	if callable.call == nil {
		return conversationTurnstileUndefined, nil
	}
	return callable.call(args)
}

type conversationTurnstileJSString struct {
	units []uint16
}

type conversationTurnstileObjectRef struct {
	path string
}

type conversationTurnstileArray struct {
	items   []any
	present []bool
}

func (array *conversationTurnstileArray) has(index int) bool {
	if array == nil || index < 0 || index >= len(array.items) {
		return false
	}
	return array.present == nil || array.present[index]
}

func (array *conversationTurnstileArray) append(value any) {
	if array == nil {
		return
	}
	array.items = append(array.items, value)
	if array.present != nil {
		array.present = append(array.present, true)
	}
}

func (array *conversationTurnstileArray) remove(index int) {
	if array == nil || index < 0 || index >= len(array.items) {
		return
	}
	copy(array.items[index:], array.items[index+1:])
	array.items[len(array.items)-1] = nil
	array.items = array.items[:len(array.items)-1]
	if array.present != nil {
		copy(array.present[index:], array.present[index+1:])
		array.present = array.present[:len(array.present)-1]
	}
}

func (array *conversationTurnstileArray) pop() any {
	if array == nil || len(array.items) == 0 {
		return conversationTurnstileUndefined
	}
	index := len(array.items) - 1
	value := any(conversationTurnstileUndefined)
	if array.has(index) {
		value = array.items[index]
	}
	array.items[index] = nil
	array.items = array.items[:index]
	if array.present != nil {
		array.present = array.present[:index]
	}
	return value
}

type conversationTurnstileBoxedPrimitive struct {
	value any
}

type conversationTurnstileLocationRef struct {
	href     string
	origin   string
	pathname string
	search   string
}

// ConversationTurnstileEnvironment supplies the browser values observed by a
// compact Sentinel challenge. ScriptSources should come from the same bootstrap
// document used to create the requirements token.
type ConversationTurnstileEnvironment struct {
	Locale                *browserprofile.Locale
	Compatibility         *sentinelcompat.Policy
	compatibilityUsage    *atomic.Bool
	Persona               browserprofile.Persona
	BrowserEnvironment    browserprofile.EnvironmentIdentity
	DeviceID              string
	PageStartedAt         time.Time
	ScriptSources         []string
	Location              string
	LocalStorageKeys      []string
	Timezone              string
	TimezoneOffsetMinutes int
}

type conversationTurnstileOrderedMap struct {
	keys         []any
	values       map[string]any
	prototype    any
	prototypeSet bool
}

func newConversationTurnstileOrderedMap() *conversationTurnstileOrderedMap {
	return &conversationTurnstileOrderedMap{values: make(map[string]any)}
}

func (ordered *conversationTurnstileOrderedMap) set(key, value any) {
	if ordered == nil {
		return
	}
	propertyKey, mapKey := conversationTurnstilePropertyKey(key)
	ordered.setWithMapKey(propertyKey, mapKey, value)
}

func (ordered *conversationTurnstileOrderedMap) setWithMapKey(propertyKey any, mapKey string, value any) {
	if ordered == nil {
		return
	}
	if ordered.values == nil {
		ordered.values = make(map[string]any)
	}
	if _, exists := ordered.values[mapKey]; !exists {
		ordered.keys = append(ordered.keys, propertyKey)
	}
	ordered.values[mapKey] = value
}

func (ordered *conversationTurnstileOrderedMap) get(key any) (any, bool) {
	if ordered == nil {
		return nil, false
	}
	_, mapKey := conversationTurnstilePropertyKey(key)
	value, exists := ordered.values[mapKey]
	return value, exists
}

func (ordered *conversationTurnstileOrderedMap) jsKeys(ctx context.Context, reserve, charge func(int) error) ([]any, error) {
	if ordered == nil || len(ordered.keys) == 0 {
		return nil, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if charge != nil {
		if err := charge(len(ordered.keys) * 32); err != nil {
			return nil, err
		}
	}
	for index, key := range ordered.keys {
		if index&255 == 0 && ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if charge != nil {
			if err := charge(conversationTurnstileStringStorageSize(key)); err != nil {
				return nil, err
			}
		}
	}
	if reserve != nil {
		if err := reserve(len(ordered.keys) * 32); err != nil {
			return nil, err
		}
	}
	keys := make([]any, len(ordered.keys))
	for index, key := range ordered.keys {
		if index&255 == 0 && ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		keys[index] = key
	}
	if err := conversationTurnstileStableSortJSKeys(ctx, keys); err != nil {
		return nil, err
	}
	return keys, nil
}

func conversationTurnstileStableSortJSKeys(ctx context.Context, keys []any) error {
	if len(keys) < 2 {
		if ctx != nil {
			return ctx.Err()
		}
		return nil
	}
	scratch := make([]any, len(keys))
	source, destination := keys, scratch
	for width := 1; width < len(keys); width *= 2 {
		operations := 0
		for start := 0; start < len(keys); start += width * 2 {
			middle := min(start+width, len(keys))
			end := min(start+width*2, len(keys))
			left, right, output := start, middle, start
			for left < middle || right < end {
				if operations&255 == 0 && ctx != nil {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				operations++
				if right < end && (left >= middle || conversationTurnstileJSKeyBefore(source[right], source[left])) {
					destination[output] = source[right]
					right++
				} else {
					destination[output] = source[left]
					left++
				}
				output++
			}
		}
		source, destination = destination, source
	}
	if &source[0] != &keys[0] {
		copy(keys, source)
	}
	return nil
}

func conversationTurnstileJSKeyBefore(left, right any) bool {
	leftIndex, leftIsIndex := conversationTurnstileArrayIndexKey(left)
	rightIndex, rightIsIndex := conversationTurnstileArrayIndexKey(right)
	if leftIsIndex != rightIsIndex {
		return leftIsIndex
	}
	return leftIsIndex && leftIndex < rightIndex
}

func conversationTurnstileArrayIndexKey(value any) (uint32, bool) {
	var key string
	switch typed := value.(type) {
	case string:
		key = typed
	case conversationTurnstileJSString:
		if len(typed.units) == 0 || len(typed.units) > 10 || len(typed.units) > 1 && typed.units[0] == '0' {
			return 0, false
		}
		var parsed uint64
		for _, unit := range typed.units {
			if unit < '0' || unit > '9' {
				return 0, false
			}
			parsed = parsed*10 + uint64(unit-'0')
			if parsed >= math.MaxUint32 {
				return 0, false
			}
		}
		return uint32(parsed), true
	default:
		return 0, false
	}
	if key == "" || len(key) > 1 && key[0] == '0' {
		return 0, false
	}
	parsed, err := strconv.ParseUint(key, 10, 32)
	if err != nil || parsed >= math.MaxUint32 || strconv.FormatUint(parsed, 10) != key {
		return 0, false
	}
	return uint32(parsed), true
}

func conversationTurnstileSortStringKeys(keys []string) {
	sort.Slice(keys, func(left, right int) bool {
		leftIndex, leftIsIndex := conversationTurnstileArrayIndexKey(keys[left])
		rightIndex, rightIsIndex := conversationTurnstileArrayIndexKey(keys[right])
		if leftIsIndex != rightIsIndex {
			return leftIsIndex
		}
		if leftIsIndex {
			return leftIndex < rightIndex
		}
		return keys[left] < keys[right]
	})
}

type conversationTurnstileProcessMapRef struct {
	vm *conversationTurnstileVM
}

type conversationTurnstileFatalError struct {
	message string
}

func (err conversationTurnstileFatalError) Error() string {
	return err.message
}

type conversationTurnstileJSError struct {
	name    string
	message string
}

type conversationTurnstileThrownValue struct {
	text string
}

func (err conversationTurnstileThrownValue) Error() string {
	return err.text
}

func (err conversationTurnstileJSError) Error() string {
	name := strings.TrimSpace(err.name)
	if name == "" {
		name = "Error"
	}
	message := strings.TrimSpace(err.message)
	if message == "" {
		return name
	}
	return name + ": " + message
}

func conversationTurnstileTypeError(message string) error {
	return conversationTurnstileJSError{name: "TypeError", message: message}
}

func conversationTurnstileErrorString(err error) string {
	if err == nil {
		return ""
	}
	var jsError conversationTurnstileJSError
	if errors.As(err, &jsError) {
		return jsError.Error()
	}
	var thrown conversationTurnstileThrownValue
	if errors.As(err, &thrown) {
		return thrown.Error()
	}
	return conversationTurnstileJSError{name: "Error", message: err.Error()}.Error()
}

func conversationTurnstileFatalInstructionError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	var fatal conversationTurnstileFatalError
	var compatibility *CompatibilityError
	if errors.As(err, &fatal) || errors.As(err, &compatibility) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

type conversationTurnstileMemoryBudget struct {
	used int
}

func (budget *conversationTurnstileMemoryBudget) reserve(size int) error {
	if size < 0 || size > conversationTurnstileMaxValueBytes {
		return conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile value exceeds %d bytes", conversationTurnstileMaxValueBytes)}
	}
	if budget == nil {
		return conversationTurnstileFatalError{message: "conversation turnstile memory budget is unavailable"}
	}
	if budget.used > conversationTurnstileMaxRuntimeBytes-size {
		return conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile runtime allocation exceeds %d bytes", conversationTurnstileMaxRuntimeBytes)}
	}
	budget.used += size
	return nil
}

type conversationTurnstileExecutionBudget struct {
	steps       int
	maxSteps    int
	runtimeWork int
}

type conversationTurnstileRegexpMatcher interface {
	String() string
	FindReaderIndex(io.RuneReader) []int
	FindReaderSubmatchIndex(io.RuneReader) []int
}

type conversationTurnstileTrailingLookaheadRegexp struct {
	pattern string
	matcher *regexp.Regexp
}

func (matcher *conversationTurnstileTrailingLookaheadRegexp) String() string {
	return matcher.pattern
}

func (matcher *conversationTurnstileTrailingLookaheadRegexp) FindReaderIndex(reader io.RuneReader) []int {
	indices := matcher.findReaderSubmatchIndex(reader)
	if indices == nil {
		return nil
	}
	return indices[:2]
}

func (matcher *conversationTurnstileTrailingLookaheadRegexp) FindReaderSubmatchIndex(reader io.RuneReader) []int {
	return matcher.findReaderSubmatchIndex(reader)
}

func (matcher *conversationTurnstileTrailingLookaheadRegexp) findReaderSubmatchIndex(reader io.RuneReader) []int {
	indices := matcher.matcher.FindReaderSubmatchIndex(reader)
	if len(indices) < 4 {
		return indices
	}
	assertionStart := indices[len(indices)-2]
	assertionEnd := indices[len(indices)-1]
	if assertionStart >= 0 && assertionEnd > assertionStart {
		indices[1] = assertionStart
	}
	return indices[:len(indices)-2]
}

type conversationTurnstileVM struct {
	compatibilityState   *conversationCompatibilityState
	compatibilityUsed    bool
	ctx                  context.Context
	values               map[string]any
	result               string
	reader               io.Reader
	now                  func() time.Time
	startedAt            time.Time
	depth                int
	queueDepth           int
	environment          map[string]any
	scriptSources        []string
	localStorageKeys     []string
	localStorageValues   map[string]string
	requirementsToken    string
	challengeEnvironment ConversationTurnstileEnvironment
	browserProfile       sentinelBrowserProfile
	memoryBudget         *conversationTurnstileMemoryBudget
	executionBudget      *conversationTurnstileExecutionBudget
	regexpCache          map[string]conversationTurnstileRegexpMatcher
	fatalErr             error
	processMap           *conversationTurnstileProcessMapRef
	settled              bool
	deferred             bool
	instructionCount     int
	compatibilityErrors  bool
	programKind          ProgramKind
	program              []any
	opcodeSignature      string
	missingValues        map[string]string
}

// BuildConversationTurnstileToken executes the compact Sentinel VM challenge
// returned in turnstile.dx using the requirements token sent to prepare.
func BuildConversationTurnstileToken(ctx context.Context, dx, requirementsToken string, reader io.Reader, now func() time.Time) (string, error) {
	return BuildConversationTurnstileTokenWithEnvironment(ctx, dx, requirementsToken, ConversationTurnstileEnvironment{}, reader, now)
}

// BuildConversationTurnstileTokenWithEnvironment executes a compact Sentinel
// challenge with the persona and script list used for the upstream request.
func BuildConversationTurnstileTokenWithEnvironment(ctx context.Context, dx, requirementsToken string, environment ConversationTurnstileEnvironment, reader io.Reader, now func() time.Time) (string, error) {
	return buildConversationTurnstileTokenWithEnvironment(ctx, dx, requirementsToken, environment, reader, now, defaultConversationTurnstileMaxSteps, 0, nil, nil)
}

func buildConversationTurnstileToken(ctx context.Context, dx, requirementsToken string, reader io.Reader, now func() time.Time, maxSteps int) (string, error) {
	return buildConversationTurnstileTokenWithEnvironment(ctx, dx, requirementsToken, ConversationTurnstileEnvironment{}, reader, now, maxSteps, 0, nil, nil)
}

func buildConversationTurnstileTokenWithEnvironment(ctx context.Context, dx, requirementsToken string, environment ConversationTurnstileEnvironment, reader io.Reader, now func() time.Time, maxSteps, depth int, memoryBudget *conversationTurnstileMemoryBudget, executionBudget *conversationTurnstileExecutionBudget) (string, error) {
	return buildConversationTurnstileTokenWithEnvironmentMode(ctx, dx, requirementsToken, environment, reader, now, maxSteps, depth, memoryBudget, executionBudget, false)
}

func solveConversationTurnstileTokenWithEnvironment(ctx context.Context, dx, requirementsToken string, environment ConversationTurnstileEnvironment, reader io.Reader, now func() time.Time) (string, error) {
	return buildConversationTurnstileTokenWithEnvironmentMode(ctx, dx, requirementsToken, environment, reader, now, defaultConversationTurnstileMaxSteps, 0, nil, nil, true)
}

type conversationTurnstilePreparedProgram struct {
	program           []any
	requirementsToken string
	memoryBudget      *conversationTurnstileMemoryBudget
	opcodeSignature   string
}

func buildConversationTurnstileTokenWithEnvironmentMode(ctx context.Context, dx, requirementsToken string, environment ConversationTurnstileEnvironment, reader io.Reader, now func() time.Time, maxSteps, depth int, memoryBudget *conversationTurnstileMemoryBudget, executionBudget *conversationTurnstileExecutionBudget, compatibilityErrors bool) (string, error) {
	prepared, err := prepareConversationTurnstileProgram(ctx, dx, requirementsToken, memoryBudget)
	if err != nil {
		return "", err
	}
	return executeConversationTurnstileProgram(ctx, prepared, environment, reader, now, maxSteps, depth, executionBudget, compatibilityErrors)
}

func prepareConversationTurnstileProgram(ctx context.Context, dx, requirementsToken string, memoryBudget *conversationTurnstileMemoryBudget) (*conversationTurnstilePreparedProgram, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(dx) > base64.StdEncoding.EncodedLen(conversationTurnstileMaxBytes) {
		return nil, fmt.Errorf("decode conversation turnstile challenge: payload exceeds %d bytes", conversationTurnstileMaxBytes)
	}
	if len(requirementsToken) > conversationTurnstileMaxValueBytes {
		return nil, fmt.Errorf("conversation turnstile requirements token exceeds %d bytes", conversationTurnstileMaxValueBytes)
	}
	dx = strings.TrimSpace(dx)
	requirementsToken = strings.TrimSpace(requirementsToken)
	if dx == "" || requirementsToken == "" {
		return nil, fmt.Errorf("invalid conversation turnstile challenge")
	}
	decoded, err := decodeConversationTurnstileDXContext(ctx, dx)
	if err != nil {
		return nil, err
	}
	if memoryBudget == nil {
		memoryBudget = &conversationTurnstileMemoryBudget{}
	}
	programData, err := xorConversationTurnstileBytesContext(ctx, decoded, []byte(requirementsToken))
	if err != nil {
		return nil, err
	}
	programValue, err := decodeConversationTurnstileJSONWithContextAndBudget(ctx, programData, memoryBudget)
	if err != nil {
		return nil, fmt.Errorf("decode conversation turnstile program: %w", err)
	}
	program, ok := conversationTurnstileSlice(programValue)
	if !ok {
		return nil, fmt.Errorf("decode conversation turnstile program: root is not an array")
	}
	return &conversationTurnstilePreparedProgram{
		program:           program,
		requirementsToken: requirementsToken,
		memoryBudget:      memoryBudget,
	}, nil
}

func executeConversationTurnstileProgram(ctx context.Context, prepared *conversationTurnstilePreparedProgram, environment ConversationTurnstileEnvironment, reader io.Reader, now func() time.Time, maxSteps, depth int, executionBudget *conversationTurnstileExecutionBudget, compatibilityErrors bool) (string, error) {
	vm, err := newConversationTurnstileVM(ctx, prepared, environment, reader, now, maxSteps, depth, executionBudget, compatibilityErrors, ProgramTurnstile)
	if err != nil {
		return "", err
	}
	return vm.runPreparedProgram()
}

func newConversationTurnstileVM(ctx context.Context, prepared *conversationTurnstilePreparedProgram, environment ConversationTurnstileEnvironment, reader io.Reader, now func() time.Time, maxSteps, depth int, executionBudget *conversationTurnstileExecutionBudget, compatibilityErrors bool, programKind ProgramKind) (*conversationTurnstileVM, error) {
	if prepared == nil || prepared.memoryBudget == nil {
		return nil, fmt.Errorf("invalid conversation turnstile challenge")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if now == nil {
		now = time.Now
	}
	if maxSteps <= 0 {
		maxSteps = defaultConversationTurnstileMaxSteps
	}
	if executionBudget == nil {
		executionBudget = &conversationTurnstileExecutionBudget{maxSteps: maxSteps}
	} else if executionBudget.maxSteps <= 0 {
		executionBudget.maxSteps = maxSteps
	}
	startedAt := now()
	if !environment.PageStartedAt.IsZero() {
		startedAt = environment.PageStartedAt
	}
	vm := &conversationTurnstileVM{
		ctx:                  ctx,
		values:               make(map[string]any),
		reader:               randomReader(reader),
		now:                  now,
		startedAt:            startedAt,
		depth:                depth,
		requirementsToken:    prepared.requirementsToken,
		challengeEnvironment: environment,
		memoryBudget:         prepared.memoryBudget,
		executionBudget:      executionBudget,
		regexpCache:          make(map[string]conversationTurnstileRegexpMatcher),
		compatibilityErrors:  compatibilityErrors,
		programKind:          programKind,
		program:              prepared.program,
		opcodeSignature:      prepared.opcodeSignature,
	}
	vm.browserProfile = resolveSentinelBrowserProfile(environment)
	vm.environment, vm.scriptSources, vm.localStorageKeys = normalizeConversationTurnstileEnvironment(environment, vm.startedAt)
	documentBody, err := vm.newDOMElement("body")
	if err != nil {
		return nil, err
	}
	vm.environment["window.document.body"] = documentBody
	vm.initializeLocalStorage()
	if err := vm.initializeCompatibilityProperties(); err != nil {
		return nil, err
	}
	vm.initialize(prepared.program, prepared.requirementsToken)
	return vm, nil
}

func (vm *conversationTurnstileVM) runPreparedProgram() (string, error) {
	if vm == nil {
		return "", fmt.Errorf("invalid conversation turnstile challenge")
	}
	if err := vm.runQueue(); err != nil {
		if fatalErr := conversationTurnstileFatalInstructionError(vm.ctx, err); fatalErr != nil {
			return "", fatalErr
		}
		message := strconv.Itoa(vm.instructionCount) + ": " + conversationTurnstileErrorString(err)
		encoded, encodeErr := vm.base64EncodeBinaryString(message)
		if encodeErr != nil {
			return "", encodeErr
		}
		return encoded, nil
	}
	if strings.TrimSpace(vm.result) == "" {
		return strconv.Itoa(vm.instructionCount), nil
	}
	return vm.result, nil
}

func (vm *conversationTurnstileVM) continuePreparedProgram(ctx context.Context, prepared *conversationTurnstilePreparedProgram, programKind ProgramKind) (string, error) {
	if vm == nil || prepared == nil || prepared.memoryBudget == nil || prepared.memoryBudget != vm.memoryBudget || prepared.requirementsToken != vm.requirementsToken {
		return "", fmt.Errorf("invalid conversation turnstile continuation")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	vm.ctx = ctx
	vm.result = ""
	vm.settled = false
	vm.deferred = false
	vm.fatalErr = nil
	vm.program = prepared.program
	vm.opcodeSignature = prepared.opcodeSignature
	vm.programKind = programKind
	vm.set(9, prepared.program)
	if vm.fatalErr != nil {
		return "", vm.fatalErr
	}
	return vm.runPreparedProgram()
}
