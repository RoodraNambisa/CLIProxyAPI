package common

import (
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// protoUppercaseSchemaTypes maps uppercase Google Protobuf Schema.Type enum
// string spellings to standard lowercase JSON Schema type names.
var protoUppercaseSchemaTypes = map[string]string{
	"STRING":  "string",
	"NUMBER":  "number",
	"INTEGER": "integer",
	"BOOLEAN": "boolean",
	"ARRAY":   "array",
	"OBJECT":  "object",
	"NULL":    "null",
}

// protoOnlySchemaKeywords are OpenAPI 3.0 / Google Protobuf Schema fields that
// are not standard JSON Schema Draft 2020-12 keywords.
var protoOnlySchemaKeywords = map[string]struct{}{
	"nullable":          {},
	"any_of":            {},
	"min_length":        {},
	"max_length":        {},
	"min_items":         {},
	"max_items":         {},
	"min_properties":    {},
	"max_properties":    {},
	"property_ordering": {},
}

// jsonSchemaOnlyKeywords are JSON Schema keywords unsupported by Google's
// Protobuf Schema message (FunctionDeclaration.parameters).
var jsonSchemaOnlyKeywords = map[string]struct{}{
	"$ref":                  {},
	"$defs":                 {},
	"definitions":           {},
	"oneOf":                 {},
	"allOf":                 {},
	"not":                   {},
	"additionalItems":       {},
	"$schema":               {},
	"$id":                   {},
	"$anchor":               {},
	"$dynamicAnchor":        {},
	"const":                 {},
	"exclusiveMinimum":      {},
	"exclusiveMaximum":      {},
	"multipleOf":            {},
	"uniqueItems":           {},
	"contains":              {},
	"minContains":           {},
	"maxContains":           {},
	"dependentRequired":     {},
	"patternProperties":     {},
	"prefixItems":           {},
	"dependentSchemas":      {},
	"dependencies":          {},
	"if":                    {},
	"then":                  {},
	"else":                  {},
	"propertyNames":         {},
	"unevaluatedProperties": {},
	"unevaluatedItems":      {},
	"contentSchema":         {},
}

// IsGeminiProtobufSchema reports whether node uses Google Protobuf Schema
// conventions (uppercase type names such as OBJECT/STRING or Protobuf-only
// fields such as nullable/any_of) without any JSON-Schema-only keywords.
func IsGeminiProtobufSchema(node gjson.Result) bool {
	if !node.IsObject() {
		return false
	}
	hasProtoFeature := false
	hasJSONSchemaOnly := false
	walkJSONSchemaFields(node, "", func(key string, val gjson.Result, _ string) {
		if hasJSONSchemaOnly {
			return
		}
		if _, isJSONOnly := jsonSchemaOnlyKeywords[key]; isJSONOnly {
			hasJSONSchemaOnly = true
			return
		}
		if _, isProtoOnly := protoOnlySchemaKeywords[key]; isProtoOnly {
			hasProtoFeature = true
			return
		}
		if key == "type" {
			if val.IsArray() {
				hasJSONSchemaOnly = true
				return
			}
			if val.Type == gjson.String {
				if _, isUpper := protoUppercaseSchemaTypes[val.Str]; isUpper {
					hasProtoFeature = true
				}
			}
		}
	})
	return hasProtoFeature && !hasJSONSchemaOnly
}

func walkJSONSchemaFields(node gjson.Result, prefix string, visit func(string, gjson.Result, string)) {
	if !node.IsObject() {
		return
	}
	node.ForEach(func(key, val gjson.Result) bool {
		name := key.String()
		path := joinInteractionsSchemaPath(prefix, name)
		visit(name, val, path)
		switch name {
		case "properties", "patternProperties", "dependentSchemas", "dependencies", "$defs", "definitions":
			if val.IsObject() {
				val.ForEach(func(propKey, propVal gjson.Result) bool {
					walkJSONSchemaFields(propVal, joinInteractionsSchemaPath(path, escapeInteractionsSchemaKey(propKey.String())), visit)
					return true
				})
			}
		case "additionalProperties", "additionalItems", "unevaluatedProperties", "unevaluatedItems",
			"if", "then", "else", "not", "contains", "propertyNames", "contentSchema":
			walkJSONSchemaFields(val, path, visit)
		case "items", "prefixItems", "anyOf", "any_of", "oneOf", "allOf":
			if name == "items" && val.IsObject() {
				walkJSONSchemaFields(val, path, visit)
			} else if val.IsArray() {
				idx := 0
				val.ForEach(func(_, item gjson.Result) bool {
					walkJSONSchemaFields(item, joinInteractionsSchemaPath(path, strconv.Itoa(idx)), visit)
					idx++
					return true
				})
			}
		}
		return true
	})
}

func joinInteractionsSchemaPath(prefix, segment string) string {
	if prefix == "" {
		return segment
	}
	return prefix + "." + segment
}

func escapeInteractionsSchemaKey(key string) string {
	if key == "" {
		return key
	}
	needsEscape := key[0] == ':' || key[0] == '[' || key[0] == '{' || key[0] == '!'
	if !needsEscape {
		for i := 0; i < len(key); i++ {
			switch key[i] {
			case '.', '\\', '|', '#', '*', '?', '@':
				needsEscape = true
			}
			if needsEscape {
				break
			}
		}
	}
	if !needsEscape {
		return key
	}
	var sb strings.Builder
	sb.Grow(len(key) + 4)
	for i := 0; i < len(key); i++ {
		b := key[i]
		if (i == 0 && (b == ':' || b == '[' || b == '{' || b == '!')) ||
			b == '.' || b == '\\' || b == '|' || b == '#' || b == '*' || b == '?' || b == '@' {
			sb.WriteByte('\\')
		}
		sb.WriteByte(b)
	}
	return sb.String()
}

// NormalizeInteractionsSchema converts Protobuf types and string-valued
// integer constraints only in schema positions. Examples and defaults are data.
func NormalizeInteractionsSchema(schema gjson.Result) string {
	return StripInteractionsSchemaRefs(NormalizeGeminiSchemaTypes(schema))
}

// NormalizeGeminiSchemaTypes keeps JSON Schema references and literal data.
// Endpoints which forbid references apply their own separate policy.
func NormalizeGeminiSchemaTypes(schema gjson.Result) string {
	raw := schema.Raw
	walkJSONSchemaFields(schema, "", func(key string, val gjson.Result, path string) {
		switch key {
		case "type":
			switch {
			case val.Type == gjson.Number:
				n, err := strconv.Atoi(val.Raw)
				if err == nil && n >= 1 && n <= 7 {
					raw, _ = sjson.Set(raw, path, []string{"", "string", "number", "integer", "boolean", "array", "object", "null"}[n])
				}
			case val.Type == gjson.String:
				if lower, ok := protoUppercaseSchemaTypes[val.Str]; ok {
					raw, _ = sjson.Set(raw, path, lower)
				}
			case val.IsArray():
				for i, t := range val.Array() {
					if lower, ok := protoUppercaseSchemaTypes[t.Str]; ok {
						raw, _ = sjson.Set(raw, path+"."+strconv.Itoa(i), lower)
					}
				}
			}
		case "minLength", "maxLength", "minItems", "maxItems", "minProperties", "maxProperties":
			if val.Type == gjson.String {
				n, err := strconv.ParseInt(val.Str, 10, 64)
				if err == nil && n >= 0 && strconv.FormatInt(n, 10) == val.Str {
					raw, _ = sjson.Set(raw, path, n)
				}
			}
		}
	})
	return raw
}
