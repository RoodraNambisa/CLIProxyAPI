package helps

import (
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/match"
)

// Delimiters inside escaped keys, quoted values or nested GJSON queries
// belong to that expression. Never treat a modifier or pipe as a write path.
func splitReplacementExpression(input, separator string) []string {
	var parts []string
	var quoted bool
	start, depth := 0, 0
	for i := 0; i < len(input); i++ {
		switch input[i] {
		case '\\':
			i++
			continue
		case '"':
			quoted = !quoted
			continue
		}
		if quoted {
			continue
		}
		switch input[i] {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth < 0 {
			return nil
		}
		if depth == 0 && strings.HasPrefix(input[i:], separator) {
			parts = append(parts, input[start:i])
			i += len(separator) - 1
			start = i + 1
		}
	}
	if quoted || depth != 0 {
		return nil
	}
	return append(parts, input[start:])
}

// Use GJSON's native query predicates to select indexes, then descend into
// the original elements. Projection output is synthetic and has no writable
// sibling context. Each conjunction is scoped to one array parent.
func replacementQueryIndexes(array gjson.Result, expression string) map[int]bool {
	result := make(map[int]bool)
	for _, alternative := range splitReplacementExpression(expression, "||") {
		var required map[int]bool
		for _, condition := range splitReplacementExpression(alternative, "&&") {
			condition = strings.TrimSpace(condition)
			if condition == "" {
				return nil
			}
			values := gjson.Get(array.Raw, "#("+condition+")#")
			matched := make(map[int]bool, len(values.Indexes))
			for _, index := range values.Indexes {
				if required == nil || required[index] {
					matched[index] = true
				}
			}
			required = matched
			if len(required) == 0 {
				break
			}
		}
		for index := range required {
			result[index] = true
		}
	}
	return result
}

func replacementKeyGlob(key string) bool {
	for i := 0; i < len(key); i++ {
		switch key[i] {
		case '\\':
			i++
		case '*', '?':
			return true
		}
	}
	return false
}

func visitReplacementPath(source gjson.Result, path string, visit func(gjson.Result)) {
	parts := splitReplacementExpression(path, ".")
	if len(parts) == 0 {
		return
	}
	var walk func(gjson.Result, []string) bool
	walk = func(node gjson.Result, steps []string) bool {
		if len(steps) == 0 {
			visit(node)
			return true
		}
		part, rest := steps[0], steps[1:]
		if part == "@this" {
			return walk(node, rest)
		}
		if part == "#" || strings.HasPrefix(part, "#(") {
			if !node.IsArray() {
				return false
			}
			all := strings.HasSuffix(part, "#")
			var selected map[int]bool
			if part != "#" {
				query := strings.TrimSuffix(part, "#")
				if !strings.HasSuffix(query, ")") || len(query) <= 3 {
					return false
				}
				selected = replacementQueryIndexes(node, query[2:len(query)-1])
			} else if len(rest) == 0 {
				return true
			}
			found := false
			node.ForEach(func(_, child gjson.Result) bool {
				if part != "#" && !selected[child.Index-node.Index] {
					return true
				}
				found = true
				walk(child, rest)
				// A first match is committed even if the suffix is missing.
				return all
			})
			return all || found
		}
		if part == "" || strings.ContainsAny(part[:1], "@![{") || strings.Contains(part, "|") {
			return false
		}
		if node.IsObject() && replacementKeyGlob(part) {
			found := false
			node.ForEach(func(key, child gjson.Result) bool {
				if match.Match(key.Str, part) {
					found = walk(child, rest)
				}
				return !found
			})
			return found
		}
		child := node.Get(part)
		return child.Exists() && walk(child, rest)
	}
	walk(source, parts)
}
