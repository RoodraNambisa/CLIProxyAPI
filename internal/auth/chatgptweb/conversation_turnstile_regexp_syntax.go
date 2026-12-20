package chatgptweb

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

func conversationTurnstileRegexpHasInvalidECMAScriptExtension(pattern string) bool {
	if _, invalidNamedCapture, _, _ := conversationTurnstileRegexpNamedCaptureAnalysis(pattern); invalidNamedCapture {
		return true
	}
	inClass := false
	for index := 0; index < len(pattern); index++ {
		switch pattern[index] {
		case '\\':
			if index+1 < len(pattern) {
				index++
			}
		case '[':
			if !inClass {
				inClass = true
			}
		case ']':
			if inClass {
				inClass = false
			}
		case '(':
			if inClass || index+1 >= len(pattern) || pattern[index+1] != '?' {
				continue
			}
			if index+2 >= len(pattern) {
				return true
			}
			switch pattern[index+2] {
			case ':', '=', '!':
				continue
			case '<':
				if index+3 >= len(pattern) {
					return true
				}
				if pattern[index+3] == '=' || pattern[index+3] == '!' {
					continue
				}
				closeIndex := strings.IndexByte(pattern[index+3:], '>')
				if closeIndex < 0 {
					return true
				}
				if _, validName := conversationTurnstileRegexpIdentifierName(pattern[index+3 : index+3+closeIndex]); !validName {
					return true
				}
			default:
				_, validModifier, modifierGroup := conversationTurnstileRegexpModifierGroup(pattern[index:])
				if !modifierGroup || !validModifier {
					return true
				}
			}
		}
	}
	return false
}

func conversationTurnstileRegexpModifierGroup(pattern string) (next int, valid, recognized bool) {
	if len(pattern) < 3 || pattern[0] != '(' || pattern[1] != '?' {
		return 0, false, false
	}
	if pattern[2] != 'i' && pattern[2] != 'm' && pattern[2] != 's' && pattern[2] != '-' {
		return 0, false, false
	}
	var enabled, disabled uint8
	negative := false
	for index := 2; index < len(pattern); index++ {
		value := pattern[index]
		if value == ':' {
			if enabled == 0 && disabled == 0 {
				return 0, false, true
			}
			return index + 1, true, true
		}
		if value == '-' {
			if negative {
				return 0, false, true
			}
			negative = true
			continue
		}
		var flag uint8
		switch value {
		case 'i':
			flag = 1
		case 'm':
			flag = 2
		case 's':
			flag = 4
		default:
			return 0, false, true
		}
		if enabled&flag != 0 || disabled&flag != 0 {
			return 0, false, true
		}
		if negative {
			disabled |= flag
		} else {
			enabled |= flag
		}
	}
	return 0, false, true
}

type conversationTurnstileRegexpBranchPath struct {
	parent      *conversationTurnstileRegexpBranchPath
	disjunction int
	alternative int
}

type conversationTurnstileRegexpBranchFrame struct {
	parent      *conversationTurnstileRegexpBranchPath
	current     *conversationTurnstileRegexpBranchPath
	disjunction int
	alternative int
}

func conversationTurnstileRegexpNamedCaptureAnalysis(pattern string) (duplicateDisjunction, invalid, hasNamedCaptures, workLimitExceeded bool) {
	inClass := false
	root := &conversationTurnstileRegexpBranchPath{disjunction: 0}
	branches := []conversationTurnstileRegexpBranchFrame{{current: root, disjunction: 0}}
	nextDisjunction := 1
	analysisWork := 0
	namedCaptures := make(map[string][]*conversationTurnstileRegexpBranchPath)
	for index := 0; index < len(pattern); index++ {
		switch pattern[index] {
		case '\\':
			if index+1 < len(pattern) {
				index++
			}
		case '[':
			if !inClass {
				inClass = true
			}
		case ']':
			if inClass {
				inClass = false
			}
		case '|':
			if !inClass {
				branch := &branches[len(branches)-1]
				branch.alternative++
				branch.current = &conversationTurnstileRegexpBranchPath{
					parent:      branch.parent,
					disjunction: branch.disjunction,
					alternative: branch.alternative,
				}
			}
		case '(':
			if inClass {
				continue
			}
			if strings.HasPrefix(pattern[index:], "(?<") && index+3 < len(pattern) && pattern[index+3] != '=' && pattern[index+3] != '!' {
				hasNamedCaptures = true
				closeOffset := strings.IndexByte(pattern[index+3:], '>')
				if closeOffset < 0 {
					return false, true, true, false
				}
				closeIndex := index + 3 + closeOffset
				name, validName := conversationTurnstileRegexpIdentifierName(pattern[index+3 : closeIndex])
				if !validName {
					return false, true, true, false
				}
				path := branches[len(branches)-1].current
				for _, previous := range namedCaptures[name] {
					exclusive, work := conversationTurnstileRegexpBranchesAreExclusive(previous, path)
					analysisWork += work
					if analysisWork > conversationTurnstileRegexpAnalysisMax {
						return duplicateDisjunction, false, true, true
					}
					if !exclusive {
						return false, true, true, false
					}
					duplicateDisjunction = true
				}
				namedCaptures[name] = append(namedCaptures[name], path)
				index = closeIndex
			}
			parent := branches[len(branches)-1].current
			path := &conversationTurnstileRegexpBranchPath{parent: parent, disjunction: nextDisjunction}
			branches = append(branches, conversationTurnstileRegexpBranchFrame{
				parent:      parent,
				current:     path,
				disjunction: nextDisjunction,
			})
			nextDisjunction++
		case ')':
			if !inClass && len(branches) > 1 {
				branches = branches[:len(branches)-1]
			}
		}
	}
	return duplicateDisjunction, false, hasNamedCaptures, false
}

func conversationTurnstileRegexpBranchesAreExclusive(left, right *conversationTurnstileRegexpBranchPath) (exclusive bool, work int) {
	for left != nil && right != nil {
		work++
		switch {
		case left.disjunction > right.disjunction:
			left = left.parent
		case left.disjunction < right.disjunction:
			right = right.parent
		default:
			if left.alternative != right.alternative {
				return true, work
			}
			left = left.parent
			right = right.parent
		}
	}
	return false, work
}

func conversationTurnstileRegexpHasDifferentEscapeSemantics(value byte) bool {
	switch value {
	case 'A', 'C', 'Q', 'a', 'z':
		return true
	default:
		return false
	}
}

func conversationTurnstileRegexpIdentityEscape(value byte) bool {
	if conversationTurnstileRegexpASCIILetter(value) {
		switch value {
		case 'b', 'B', 'd', 'D', 'f', 'n', 'r', 's', 'S', 't', 'v', 'w', 'W', 'x', 'u', 'c', 'k':
			return false
		default:
			return true
		}
	}
	switch value {
	case '/', '-', ',', '=', '!', '#', '%', '&', ':', ';', '<', '>', '@', '_', '`', '~', '\'', '"':
		return true
	default:
		return false
	}
}

func conversationTurnstileRegexpASCIILetter(value byte) bool {
	return value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z'
}

func conversationTurnstileRegexpHex(value string) bool {
	if len(value) != 4 {
		return false
	}
	for index := 0; index < len(value); index++ {
		if !((value[index] >= '0' && value[index] <= '9') ||
			(value[index] >= 'a' && value[index] <= 'f') ||
			(value[index] >= 'A' && value[index] <= 'F')) {
			return false
		}
	}
	return true
}

func conversationTurnstileRegexpHexBytes(value string) bool {
	if len(value) != 2 {
		return false
	}
	for index := 0; index < len(value); index++ {
		if !((value[index] >= '0' && value[index] <= '9') ||
			(value[index] >= 'a' && value[index] <= 'f') ||
			(value[index] >= 'A' && value[index] <= 'F')) {
			return false
		}
	}
	return true
}

func conversationTurnstileRegexpRepeat(pattern string, index int) (int, string, bool, bool) {
	end := index + 1
	commaCount := 0
	for end < len(pattern) && pattern[end] != '}' {
		if pattern[end] == ',' {
			commaCount++
			if commaCount > 1 {
				return 0, "", false, false
			}
		} else if pattern[end] < '0' || pattern[end] > '9' {
			return 0, "", false, false
		}
		end++
	}
	if end >= len(pattern) {
		return 0, "", false, false
	}
	end++
	content := pattern[index+1 : end-1]
	minimum := content
	maximum := ""
	unbounded := false
	if comma := strings.IndexByte(content, ','); comma >= 0 {
		minimum = content[:comma]
		maximum = content[comma+1:]
		unbounded = maximum == ""
	}
	if !conversationTurnstileRegexpDecimal(minimum) || (!unbounded && strings.Contains(content, ",") && !conversationTurnstileRegexpDecimal(maximum)) {
		return 0, "", false, false
	}
	if maximum != "" && conversationTurnstileRegexpDecimalCompare(minimum, maximum) > 0 {
		return 0, "", false, false
	}
	tooLarge := conversationTurnstileRegexpDecimalGreaterThan1000(minimum) ||
		(maximum != "" && conversationTurnstileRegexpDecimalGreaterThan1000(maximum))
	if !tooLarge {
		return end, pattern[index:end], false, true
	}
	if !strings.Contains(content, ",") {
		return end, "{1}", true, true
	}
	if unbounded {
		return end, "{1,}", true, true
	}
	if conversationTurnstileRegexpDecimalCompare(minimum, maximum) == 0 {
		return end, "{1}", true, true
	}
	return end, "{1,2}", true, true
}

func conversationTurnstileRegexpDecimal(value string) bool {
	if value == "" {
		return false
	}
	for index := 0; index < len(value); index++ {
		if value[index] < '0' || value[index] > '9' {
			return false
		}
	}
	return true
}

func conversationTurnstileRegexpDecimalGreaterThan1000(value string) bool {
	value = strings.TrimLeft(value, "0")
	if value == "" {
		return false
	}
	return len(value) > 4 || len(value) == 4 && value > "1000"
}

func conversationTurnstileRegexpDecimalCompare(left, right string) int {
	left = strings.TrimLeft(left, "0")
	right = strings.TrimLeft(right, "0")
	if left == "" {
		left = "0"
	}
	if right == "" {
		right = "0"
	}
	if len(left) < len(right) {
		return -1
	}
	if len(left) > len(right) {
		return 1
	}
	return strings.Compare(left, right)
}

func conversationTurnstileRegexpIdentifier(name string) bool {
	_, valid := conversationTurnstileRegexpIdentifierName(name)
	return valid
}

func conversationTurnstileRegexpIdentifierName(name string) (string, bool) {
	if name == "" {
		return "", false
	}
	var normalized strings.Builder
	normalized.Grow(len(name))
	first := true
	for index := 0; index < len(name); {
		value, next, valid := conversationTurnstileRegexpIdentifierRune(name, index)
		if !valid || first && !conversationTurnstileRegexpIdentifierStart(value) || !first && !conversationTurnstileRegexpIdentifierContinue(value) {
			return "", false
		}
		normalized.WriteRune(value)
		first = false
		index = next
	}
	return normalized.String(), !first
}

func conversationTurnstileRegexpIdentifierRune(name string, index int) (rune, int, bool) {
	if index >= len(name) {
		return 0, index, false
	}
	if name[index] != '\\' {
		value, size := utf8.DecodeRuneInString(name[index:])
		return value, index + size, value != utf8.RuneError || size > 1
	}
	if index+2 > len(name) || name[index+1] != 'u' {
		return 0, index, false
	}
	if index+2 < len(name) && name[index+2] == '{' {
		closeOffset := strings.IndexByte(name[index+3:], '}')
		if closeOffset < 0 {
			return 0, index, false
		}
		closeIndex := index + 3 + closeOffset
		hexValue := name[index+3 : closeIndex]
		if hexValue == "" || len(hexValue) > 6 {
			return 0, index, false
		}
		decoded, err := strconv.ParseUint(hexValue, 16, 32)
		value := rune(decoded)
		if err != nil || value > utf8.MaxRune || value >= 0xd800 && value <= 0xdfff {
			return 0, index, false
		}
		return value, closeIndex + 1, true
	}
	if index+6 > len(name) || !conversationTurnstileRegexpHex(name[index+2:index+6]) {
		return 0, index, false
	}
	decoded, _ := strconv.ParseUint(name[index+2:index+6], 16, 16)
	value := rune(decoded)
	next := index + 6
	if value >= 0xd800 && value <= 0xdbff {
		if next+6 > len(name) || name[next] != '\\' || name[next+1] != 'u' || !conversationTurnstileRegexpHex(name[next+2:next+6]) {
			return 0, index, false
		}
		lowValue, _ := strconv.ParseUint(name[next+2:next+6], 16, 16)
		low := rune(lowValue)
		if low < 0xdc00 || low > 0xdfff {
			return 0, index, false
		}
		return utf16.DecodeRune(value, low), next + 6, true
	}
	if value >= 0xdc00 && value <= 0xdfff {
		return 0, index, false
	}
	return value, next, true
}

func conversationTurnstileRegexpIdentifierStart(value rune) bool {
	return value == '$' || value == '_' || unicode.IsLetter(value) || unicode.Is(unicode.Nl, value) || unicode.Is(unicode.Other_ID_Start, value)
}

func conversationTurnstileRegexpIdentifierContinue(value rune) bool {
	return conversationTurnstileRegexpIdentifierStart(value) || value == '\u200c' || value == '\u200d' ||
		unicode.Is(unicode.Mn, value) || unicode.Is(unicode.Mc, value) || unicode.Is(unicode.Nd, value) ||
		unicode.Is(unicode.Pc, value) || unicode.Is(unicode.Other_ID_Continue, value)
}

type conversationTurnstileContextRuneReader struct {
	ctx    context.Context
	reader *strings.Reader
	err    error
}

func (reader *conversationTurnstileContextRuneReader) ReadRune() (rune, int, error) {
	if reader.ctx != nil {
		if err := reader.ctx.Err(); err != nil {
			reader.err = err
			return 0, 0, err
		}
	}
	return reader.reader.ReadRune()
}

func (vm *conversationTurnstileVM) regexpMatchIndices(matcher conversationTurnstileRegexpMatcher, text string, submatches bool) ([]int, error) {
	patternSize := len(matcher.String())
	if patternSize < 1 {
		patternSize = 1
	}
	if len(text) > conversationTurnstileMaxRuntimeWork/patternSize {
		return nil, conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile runtime work exceeds %d bytes", conversationTurnstileMaxRuntimeWork)}
	}
	if err := vm.chargeRuntimeWork(len(text) * patternSize); err != nil {
		return nil, err
	}
	reader := &conversationTurnstileContextRuneReader{ctx: vm.ctx, reader: strings.NewReader(text)}
	var indices []int
	if submatches {
		indices = matcher.FindReaderSubmatchIndex(reader)
	} else {
		indices = matcher.FindReaderIndex(reader)
	}
	if reader.err != nil {
		return nil, reader.err
	}
	return indices, nil
}

func conversationTurnstileRegexpSizeError() error {
	return conversationTurnstileFatalError{message: fmt.Sprintf("conversation turnstile regular expression exceeds %d bytes", conversationTurnstileMaxRegexpBytes)}
}
