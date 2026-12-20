package chatgptweb

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

func (vm *conversationTurnstileVM) compileRegexp(value any) (conversationTurnstileRegexpMatcher, error) {
	hasIsolatedSurrogate := false
	switch typed := value.(type) {
	case string:
		if len(typed) > conversationTurnstileMaxRegexpBytes {
			return nil, conversationTurnstileRegexpSizeError()
		}
	case conversationTurnstileJSString:
		if len(typed.units) > conversationTurnstileMaxRegexpBytes {
			return nil, conversationTurnstileRegexpSizeError()
		}
		hasIsolatedSurrogate = conversationTurnstileHasIsolatedSurrogate(typed.units)
	}
	pattern, err := conversationTurnstileStringLimited(value, conversationTurnstileMaxRegexpBytes+1)
	if err != nil {
		return nil, err
	}
	if len(pattern) > conversationTurnstileMaxRegexpBytes {
		return nil, conversationTurnstileRegexpSizeError()
	}
	if err = vm.chargeRuntimeWork(conversationTurnstileStringStorageSize(value) + len(pattern)); err != nil {
		return nil, err
	}
	if err = vm.reserveRuntimeBytes(len(pattern)); err != nil {
		return nil, err
	}
	if vm.compatibilityErrors && hasIsolatedSurrogate {
		patternHash := sha256.Sum256([]byte(pattern))
		return nil, vm.compatibilityError(
			SentinelCompatibilityUnsupportedValue,
			"RegExp:"+hex.EncodeToString(patternHash[:]),
			errors.New("JavaScript regular expression with an isolated UTF-16 surrogate is not supported by the Go VM"),
		)
	}
	if vm.regexpCache == nil {
		vm.regexpCache = make(map[string]conversationTurnstileRegexpMatcher)
	}
	if matcher := vm.regexpCache[pattern]; matcher != nil {
		return matcher, nil
	}
	if conversationTurnstileRegexpHasInvalidECMAScriptExtension(pattern) {
		return nil, errors.New("invalid JavaScript regular expression")
	}
	if err = vm.reserveRuntimeBytes(256 + len(pattern)*8); err != nil {
		return nil, err
	}
	var matcher conversationTurnstileRegexpMatcher
	compiled, err := regexp.Compile(pattern)
	nativeRE2 := err == nil
	if err == nil {
		matcher = compiled
	} else if trailing, ok := conversationTurnstileCompileTrailingLookaheadRegexp(pattern); ok {
		matcher = trailing
		err = nil
	}
	if vm.compatibilityErrors && ((err == nil && nativeRE2 && conversationTurnstileRegexpHasDifferentRE2Semantics(pattern)) ||
		(err != nil && conversationTurnstileJavaScriptOnlyRegexp(pattern))) {
		patternHash := sha256.Sum256([]byte(pattern))
		return nil, vm.compatibilityError(
			SentinelCompatibilityUnsupportedValue,
			"RegExp:"+hex.EncodeToString(patternHash[:]),
			errors.New("JavaScript regular expression is not supported by the Go VM"),
		)
	}
	if err != nil {
		return nil, err
	}
	vm.regexpCache[pattern] = matcher
	return matcher, nil
}

func conversationTurnstileCompileTrailingLookaheadRegexp(pattern string) (conversationTurnstileRegexpMatcher, bool) {
	const (
		lookaheadPrefix = "(?=["
		lookaheadSuffix = "|$)"
	)
	start := strings.LastIndex(pattern, lookaheadPrefix)
	if start < 0 || !strings.HasSuffix(pattern, lookaheadSuffix) {
		return nil, false
	}
	backslashes := 0
	for index := start - 1; index >= 0 && pattern[index] == '\\'; index-- {
		backslashes++
	}
	if backslashes%2 != 0 {
		return nil, false
	}
	classStart := start + len("(?=")
	classEnd := len(pattern) - len(lookaheadSuffix)
	if classEnd <= classStart+1 || pattern[classStart] != '[' || pattern[classEnd-1] != ']' {
		return nil, false
	}
	characterClass := pattern[classStart:classEnd]
	for index := 1; index < len(characterClass)-1; index++ {
		value := characterClass[index]
		if value < 0x20 || value > 0x7e || strings.ContainsRune(`\[]^-`, rune(value)) {
			return nil, false
		}
	}
	transformed := pattern[:start] + "(" + characterClass + "|$)"
	compiled, err := regexp.Compile(transformed)
	if err != nil {
		return nil, false
	}
	return &conversationTurnstileTrailingLookaheadRegexp{pattern: pattern, matcher: compiled}, true
}

func conversationTurnstileJavaScriptOnlyRegexp(pattern string) bool {
	transformed, compatible := conversationTurnstileRegexpForRE2Validation(pattern)
	if !compatible {
		return false
	}
	_, err := regexp.Compile(transformed)
	return err == nil
}

// Escape validation records references for the final named-group check.
// The main parser owns the class and group stacks.
type regexpEscapeValidation struct {
	named bool
	refs  []string
	bare  int
}

func (v *regexpEscapeValidation) appendEscape(transformed *strings.Builder, pattern string, index int) (nextIndex int, jsOnly bool, ok bool) {
	if index+1 >= len(pattern) {
		return 0, false, false
	}
	next := pattern[index+1]
	if next >= '0' && next <= '9' {
		end := index + 2
		for end < len(pattern) && pattern[end] >= '0' && pattern[end] <= '9' {
			end++
		}
		transformed.WriteByte('x')
		jsOnly = true
		index = end
		return index, jsOnly, true
	}
	if v.named && next == 'k' && index+2 < len(pattern) && pattern[index+2] == '<' {
		closeIndex := strings.IndexByte(pattern[index+3:], '>')
		if closeIndex < 0 {
			return 0, false, false
		}
		closeIndex += index + 3
		name, validName := conversationTurnstileRegexpIdentifierName(pattern[index+3 : closeIndex])
		if !validName {
			return 0, false, false
		}
		v.refs = append(v.refs, name)
		transformed.WriteByte('x')
		jsOnly = true
		index = closeIndex + 1
		return index, jsOnly, true
	}
	if next == 'k' {
		v.bare++
		transformed.WriteByte('k')
		jsOnly = true
		index += 2
		return index, jsOnly, true
	}
	if next == 'u' {
		transformed.WriteByte('x')
		jsOnly = true
		if index+6 <= len(pattern) && conversationTurnstileRegexpHex(pattern[index+2:index+6]) {
			index += 6
		} else {
			index += 2
		}
		return index, jsOnly, true
	}
	if next == 'x' {
		if index+4 <= len(pattern) && conversationTurnstileRegexpHexBytes(pattern[index+2:index+4]) {
			transformed.WriteString(pattern[index : index+4])
			index += 4
		} else {
			transformed.WriteByte('x')
			jsOnly = true
			index += 2
		}
		return index, jsOnly, true
	}
	if next == 'c' {
		transformed.WriteByte('x')
		jsOnly = true
		if index+2 < len(pattern) && conversationTurnstileRegexpASCIILetter(pattern[index+2]) {
			index += 3
		} else {
			index += 2
		}
		return index, jsOnly, true
	}
	if next >= utf8.RuneSelf {
		value, size := utf8.DecodeRuneInString(pattern[index+1:])
		if value == utf8.RuneError && size == 1 {
			return 0, false, false
		}
		transformed.WriteString(pattern[index+1 : index+1+size])
		jsOnly = true
		index += 1 + size
		return index, jsOnly, true
	}
	if conversationTurnstileRegexpIdentityEscape(next) {
		transformed.WriteByte(next)
		jsOnly = true
		index += 2
		return index, jsOnly, true
	}
	transformed.WriteByte(pattern[index])
	transformed.WriteByte(next)
	index += 2
	return index, jsOnly, true
}

func conversationTurnstileRegexpForRE2Validation(pattern string) (string, bool) {
	type groupKind uint8
	const (
		groupCapture groupKind = iota
		groupLookahead
		groupLookbehind
	)
	_, invalidNamedCapture, patternHasNamedCaptures, _ := conversationTurnstileRegexpNamedCaptureAnalysis(pattern)
	if invalidNamedCapture {
		return "", false
	}
	var transformed strings.Builder
	transformed.Grow(len(pattern))
	groups := make([]groupKind, 0, 8)
	namedCaptures := make(map[string]struct{})
	escapes := regexpEscapeValidation{named: patternHasNamedCaptures}
	javascriptOnly := false
	inClass := false
	closedGroup := groupCapture
	hasClosedGroup := false

	for index := 0; index < len(pattern); {
		current := pattern[index]
		if hasClosedGroup {
			if closedGroup == groupLookbehind {
				switch current {
				case '*', '+', '?':
					return "", false
				case '{':
					if _, _, _, validRepeat := conversationTurnstileRegexpRepeat(pattern, index); validRepeat {
						return "", false
					}
				}
			}
			hasClosedGroup = false
		}
		if inClass {
			if current == '\\' {
				next, jsOnly, named := appendRegexpClassEscape(&transformed, pattern, index)
				if next < 0 {
					return "", false
				}
				javascriptOnly = javascriptOnly || jsOnly
				if named {
					escapes.bare++
				}
				index = next
				continue
			}
			transformed.WriteByte(current)
			index++
			if current == ']' {
				inClass = false
			}
			continue
		}

		switch current {
		case '[':
			if strings.HasPrefix(pattern[index:], "[]") {
				transformed.WriteByte('x')
				javascriptOnly = true
				index += 2
				continue
			}
			if strings.HasPrefix(pattern[index:], "[^]") {
				transformed.WriteByte('.')
				javascriptOnly = true
				index += 3
				continue
			}
			inClass = true
			transformed.WriteByte(current)
			index++
		case '\\':
			end, jsOnly, ok := escapes.appendEscape(&transformed, pattern, index)
			if !ok {
				return "", false
			}
			javascriptOnly = javascriptOnly || jsOnly
			index = end
		case '(':
			switch {
			case strings.HasPrefix(pattern[index:], "(?<=") || strings.HasPrefix(pattern[index:], "(?<!"):
				transformed.WriteByte('(')
				groups = append(groups, groupLookbehind)
				javascriptOnly = true
				index += 4
			case strings.HasPrefix(pattern[index:], "(?=") || strings.HasPrefix(pattern[index:], "(?!"):
				transformed.WriteByte('(')
				groups = append(groups, groupLookahead)
				javascriptOnly = true
				index += 3
			case strings.HasPrefix(pattern[index:], "(?:"):
				transformed.WriteByte('(')
				groups = append(groups, groupCapture)
				javascriptOnly = true
				index += 3
			case strings.HasPrefix(pattern[index:], "(?<"):
				closeIndex := strings.IndexByte(pattern[index+3:], '>')
				if closeIndex < 0 {
					return "", false
				}
				closeIndex += index + 3
				name, validName := conversationTurnstileRegexpIdentifierName(pattern[index+3 : closeIndex])
				if !validName {
					return "", false
				}
				namedCaptures[name] = struct{}{}
				transformed.WriteByte('(')
				groups = append(groups, groupCapture)
				javascriptOnly = true
				index = closeIndex + 1
			default:
				next, validModifier, modifierGroup := conversationTurnstileRegexpModifierGroup(pattern[index:])
				if modifierGroup {
					if !validModifier {
						return "", false
					}
					transformed.WriteByte('(')
					groups = append(groups, groupCapture)
					javascriptOnly = true
					index += next
				} else if strings.HasPrefix(pattern[index:], "(?") {
					return "", false
				} else {
					transformed.WriteByte(current)
					groups = append(groups, groupCapture)
					index++
				}
			}
		case ')':
			if len(groups) == 0 {
				return "", false
			}
			closedGroup = groups[len(groups)-1]
			hasClosedGroup = true
			groups = groups[:len(groups)-1]
			transformed.WriteByte(current)
			index++
		case '{':
			end, replacement, onlyJavaScript, valid := conversationTurnstileRegexpRepeat(pattern, index)
			if !valid {
				transformed.WriteByte(current)
				index++
				continue
			}
			transformed.WriteString(replacement)
			javascriptOnly = javascriptOnly || onlyJavaScript
			index = end
		default:
			transformed.WriteByte(current)
			index++
		}
	}
	if inClass || len(groups) != 0 || !javascriptOnly {
		return "", false
	}
	if patternHasNamedCaptures {
		if escapes.bare > 0 {
			return "", false
		}
		for _, name := range escapes.refs {
			if _, exists := namedCaptures[name]; !exists {
				return "", false
			}
		}
	}
	return transformed.String(), true
}

// appendRegexpClassEscape consumes one escaped character. A negative index means malformed input.
func appendRegexpClassEscape(transformed *strings.Builder, pattern string, index int) (endIndex int, javascriptOnly, bareNamed bool) {
	if index+1 >= len(pattern) {
		return -1, false, false
	}
	next := pattern[index+1]
	switch {
	case next >= utf8.RuneSelf:
		value, size := utf8.DecodeRuneInString(pattern[index+1:])
		if value == utf8.RuneError && size == 1 {
			return -1, false, false
		}
		transformed.WriteString(pattern[index+1 : index+1+size])
		javascriptOnly = true
		index += 1 + size
	case next == 'b':
		transformed.WriteString(`\x08`)
		javascriptOnly = true
		index += 2
	case next == 'B':
		transformed.WriteByte('B')
		javascriptOnly = true
		index += 2
	case next >= '0' && next <= '9':
		end := index + 2
		for end < len(pattern) && pattern[end] >= '0' && pattern[end] <= '9' {
			end++
		}
		transformed.WriteByte('x')
		javascriptOnly = true
		index = end
	case next == 'k':
		bareNamed = true
		transformed.WriteByte('k')
		javascriptOnly = true
		index += 2
	case next == 'u':
		transformed.WriteByte('x')
		javascriptOnly = true
		if index+6 <= len(pattern) && conversationTurnstileRegexpHex(pattern[index+2:index+6]) {
			index += 6
		} else {
			index += 2
		}
	case next == 'x':
		if index+4 <= len(pattern) && conversationTurnstileRegexpHexBytes(pattern[index+2:index+4]) {
			transformed.WriteString(pattern[index : index+4])
			index += 4
		} else {
			transformed.WriteByte('x')
			javascriptOnly = true
			index += 2
		}
	case next == 'c':
		transformed.WriteByte('x')
		javascriptOnly = true
		if index+2 < len(pattern) && conversationTurnstileRegexpASCIILetter(pattern[index+2]) {
			index += 3
		} else {
			index += 2
		}
	case conversationTurnstileRegexpIdentityEscape(next):
		if next == '-' {
			transformed.WriteString(`\-`)
		} else {
			transformed.WriteByte(next)
		}
		javascriptOnly = true
		index += 2
	default:
		transformed.WriteByte(pattern[index])
		transformed.WriteByte(next)
		index += 2
	}
	return index, javascriptOnly, bareNamed
}

func conversationTurnstileRegexpHasDifferentRE2Semantics(pattern string) bool {
	for _, value := range pattern {
		if value > 0xffff {
			return true
		}
	}
	if conversationTurnstileRegexpClassRangeCoversSurrogate(pattern) {
		return true
	}
	if duplicateNamedCapture, _, _, analysisLimited := conversationTurnstileRegexpNamedCaptureAnalysis(pattern); duplicateNamedCapture || analysisLimited {
		return true
	}
	inClass := false
	for index := 0; index < len(pattern); index++ {
		switch pattern[index] {
		case '[':
			if inClass {
				if strings.HasPrefix(pattern[index:], "[:") {
					return true
				}
			} else {
				if strings.HasPrefix(pattern[index:], "[[:") || strings.HasPrefix(pattern[index:], "[^") {
					return true
				}
				inClass = true
			}
		case ']':
			if inClass {
				inClass = false
			}
		case '\\':
			if index+1 >= len(pattern) {
				return false
			}
			next := pattern[index+1]
			if next >= '0' && next <= '9' {
				return true
			}
			if next == 'p' || next == 'P' || next == 's' || next == 'S' || next == 'D' || next == 'W' ||
				(next == 'x' && index+2 < len(pattern) && pattern[index+2] == '{') {
				return true
			}
			if (inClass && next == 'b') || conversationTurnstileRegexpHasDifferentEscapeSemantics(next) {
				return true
			}
			index++
		case '.', '$':
			if !inClass {
				return true
			}
		case '(':
			if !inClass {
				_, validModifier, modifierGroup := conversationTurnstileRegexpModifierGroup(pattern[index:])
				if modifierGroup && validModifier {
					return true
				}
			}
		}
	}
	return false
}

func conversationTurnstileRegexpClassRangeCoversSurrogate(pattern string) bool {
	inClass := false
	var previous rune
	previousValid := false
	previousUnknown := false
	for index := 0; index < len(pattern); {
		if !inClass {
			if pattern[index] == '\\' {
				_, end, _, _ := conversationTurnstileRegexpClassAtom(pattern, index)
				if end <= index {
					index++
				} else {
					index = end
				}
				continue
			}
			value, end, valid, _ := conversationTurnstileRegexpClassAtom(pattern, index)
			if !valid {
				index++
				continue
			}
			if value == '[' {
				inClass = true
				previousValid = false
				previousUnknown = false
			}
			index = end
			continue
		}
		if pattern[index] == ']' {
			inClass = false
			previousValid = false
			previousUnknown = false
			index++
			continue
		}
		if pattern[index] == '-' && (previousValid || previousUnknown) && index+1 < len(pattern) && pattern[index+1] != ']' {
			next, end, nextValid, nextUnknown := conversationTurnstileRegexpClassAtom(pattern, index+1)
			if previousUnknown || nextUnknown {
				return true
			}
			if nextValid && previous <= 0xdfff && next >= 0xd800 {
				return true
			}
			previous = next
			previousValid = nextValid
			previousUnknown = false
			index = end
			continue
		}
		value, end, valid, unknown := conversationTurnstileRegexpClassAtom(pattern, index)
		previous = value
		previousValid = valid
		previousUnknown = unknown
		if end <= index {
			index++
		} else {
			index = end
		}
	}
	return false
}

func conversationTurnstileRegexpClassAtom(pattern string, index int) (value rune, end int, valid, unknown bool) {
	if index >= len(pattern) {
		return 0, index, false, false
	}
	if pattern[index] != '\\' {
		value, size := utf8.DecodeRuneInString(pattern[index:])
		if value == utf8.RuneError && size == 1 {
			return 0, index + 1, false, false
		}
		return value, index + size, true, false
	}
	if index+1 >= len(pattern) {
		return 0, index + 1, false, false
	}
	next := pattern[index+1]
	if next >= utf8.RuneSelf {
		value, size := utf8.DecodeRuneInString(pattern[index+1:])
		if value == utf8.RuneError && size == 1 {
			return 0, index + 2, false, false
		}
		return value, index + 1 + size, true, false
	}
	switch next {
	case 'b':
		return '\b', index + 2, true, false
	case 'f':
		return '\f', index + 2, true, false
	case 'n':
		return '\n', index + 2, true, false
	case 'r':
		return '\r', index + 2, true, false
	case 't':
		return '\t', index + 2, true, false
	case 'v':
		return '\v', index + 2, true, false
	case 'x':
		if index+4 <= len(pattern) && conversationTurnstileRegexpHexBytes(pattern[index+2:index+4]) {
			decoded, _ := strconv.ParseUint(pattern[index+2:index+4], 16, 8)
			return rune(decoded), index + 4, true, false
		}
		return 'x', index + 2, true, false
	case 'u':
		if index+6 <= len(pattern) && conversationTurnstileRegexpHex(pattern[index+2:index+6]) {
			decoded, _ := strconv.ParseUint(pattern[index+2:index+6], 16, 16)
			return rune(decoded), index + 6, true, false
		}
		return 'u', index + 2, true, false
	case 'c':
		if index+2 < len(pattern) && conversationTurnstileRegexpASCIILetter(pattern[index+2]) {
			return rune(pattern[index+2] % 32), index + 3, true, false
		}
		return 0, index + 2, false, true
	case '0':
		if index+2 >= len(pattern) || pattern[index+2] < '0' || pattern[index+2] > '9' {
			return 0, index + 2, true, false
		}
		return 0, index + 2, false, true
	case '1', '2', '3', '4', '5', '6', '7', '8', '9', 'd', 'D', 's', 'S', 'w', 'W', 'p', 'P', 'k':
		return 0, index + 2, false, true
	default:
		return rune(next), index + 2, true, false
	}
}
