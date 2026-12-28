package gemini

import (
	"testing"

	"github.com/tidwall/gjson"
)

func TestBackfillEmptyFunctionResponseNames_Single(t *testing.T) {
	input := []byte(`{
		"contents": [
			{
				"role": "model",
				"parts": [
					{"functionCall": {"name": "Bash", "args": {"cmd": "ls"}}}
				]
			},
			{
				"role": "user",
				"parts": [
					{"functionResponse": {"name": "", "response": {"output": "file1.txt"}}}
				]
			}
		]
	}`)

	out := backfillEmptyFunctionResponseNames(input)

	name := gjson.GetBytes(out, "contents.1.parts.0.functionResponse.name").String()
	if name != "Bash" {
		t.Errorf("Expected backfilled name 'Bash', got '%s'", name)
	}
}

func TestBackfillEmptyFunctionResponseNames_Parallel(t *testing.T) {
	input := []byte(`{
		"contents": [
			{
				"role": "model",
				"parts": [
					{"functionCall": {"name": "Read", "args": {"path": "/a"}}},
					{"functionCall": {"name": "Grep", "args": {"pattern": "x"}}}
				]
			},
			{
				"role": "user",
				"parts": [
					{"functionResponse": {"name": "", "response": {"result": "content a"}}},
					{"functionResponse": {"name": "", "response": {"result": "match x"}}}
				]
			}
		]
	}`)

	out := backfillEmptyFunctionResponseNames(input)

	name0 := gjson.GetBytes(out, "contents.1.parts.0.functionResponse.name").String()
	name1 := gjson.GetBytes(out, "contents.1.parts.1.functionResponse.name").String()
	if name0 != "Read" {
		t.Errorf("Expected first name 'Read', got '%s'", name0)
	}
	if name1 != "Grep" {
		t.Errorf("Expected second name 'Grep', got '%s'", name1)
	}
}

func TestBackfillEmptyFunctionResponseNames_PreservesExisting(t *testing.T) {
	input := []byte(`{
		"contents": [
			{
				"role": "model",
				"parts": [
					{"functionCall": {"name": "Bash", "args": {}}}
				]
			},
			{
				"role": "user",
				"parts": [
					{"functionResponse": {"name": "Bash", "response": {"result": "ok"}}}
				]
			}
		]
	}`)

	out := backfillEmptyFunctionResponseNames(input)

	name := gjson.GetBytes(out, "contents.1.parts.0.functionResponse.name").String()
	if name != "Bash" {
		t.Errorf("Expected preserved name 'Bash', got '%s'", name)
	}
}

func TestConvertGeminiRequestToGemini_BackfillsEmptyName(t *testing.T) {
	input := []byte(`{
		"contents": [
			{
				"role": "model",
				"parts": [
					{"functionCall": {"name": "Bash", "args": {"cmd": "ls"}}}
				]
			},
			{
				"role": "user",
				"parts": [
					{"functionResponse": {"name": "", "response": {"output": "file1.txt"}}}
				]
			}
		]
	}`)

	out := ConvertGeminiRequestToGemini("", input, false)

	name := gjson.GetBytes(out, "contents.1.parts.0.functionResponse.name").String()
	if name != "Bash" {
		t.Errorf("Expected backfilled name 'Bash', got '%s'", name)
	}
}

func TestBackfillEmptyFunctionResponseNames_MoreResponsesThanCalls(t *testing.T) {
	// Extra responses beyond the call count should not panic and should be left unchanged.
	input := []byte(`{
		"contents": [
			{
				"role": "model",
				"parts": [
					{"functionCall": {"name": "Bash", "args": {}}}
				]
			},
			{
				"role": "user",
				"parts": [
					{"functionResponse": {"name": "", "response": {"result": "ok"}}},
					{"functionResponse": {"name": "", "response": {"result": "extra"}}}
				]
			}
		]
	}`)

	out := backfillEmptyFunctionResponseNames(input)

	name0 := gjson.GetBytes(out, "contents.1.parts.0.functionResponse.name").String()
	if name0 != "Bash" {
		t.Errorf("Expected first name 'Bash', got '%s'", name0)
	}
	// Second response has no matching call, should remain empty
	name1 := gjson.GetBytes(out, "contents.1.parts.1.functionResponse.name").String()
	if name1 != "" {
		t.Errorf("Expected second name to remain empty, got '%s'", name1)
	}
}

func TestBackfillEmptyFunctionResponseNames_MultipleGroups(t *testing.T) {
	// Two sequential call/response groups should each get correct names.
	input := []byte(`{
		"contents": [
			{
				"role": "model",
				"parts": [
					{"functionCall": {"name": "Read", "args": {}}}
				]
			},
			{
				"role": "user",
				"parts": [
					{"functionResponse": {"name": "", "response": {"result": "content"}}}
				]
			},
			{
				"role": "model",
				"parts": [
					{"functionCall": {"name": "Grep", "args": {}}}
				]
			},
			{
				"role": "user",
				"parts": [
					{"functionResponse": {"name": "", "response": {"result": "match"}}}
				]
			}
		]
	}`)

	out := backfillEmptyFunctionResponseNames(input)

	name0 := gjson.GetBytes(out, "contents.1.parts.0.functionResponse.name").String()
	name1 := gjson.GetBytes(out, "contents.3.parts.0.functionResponse.name").String()
	if name0 != "Read" {
		t.Errorf("Expected first group name 'Read', got '%s'", name0)
	}
	if name1 != "Grep" {
		t.Errorf("Expected second group name 'Grep', got '%s'", name1)
	}
}

func TestGeminiNativeHistoryAndDeclarationSpelling(t *testing.T) {
	raw := []byte(`{
	"tools":[{"functionDeclarations":[{"name":"one","parameters":{"type":"OBJECT","properties":{"type":{"type":"STRING","maxLength":"8"}},"default":{"type":"INTEGER"}}}]},
	{"function_declarations":[{"name":"two","parameters":{"type":"ARRAY","items":{"type":"INTEGER"}}},{"name":"three","parameters":{"type":"OBJECT"},"parameters_json_schema":{"$ref":"#/$defs/a"}}]}],
	"contents":[{"role":"model","parts":[{"functionCall":{"id":"a","name":"one"},"thoughtSignature":"provider-data"},{"functionCall":{"id":"b","name":"two"}}]},
	{"role":"user","parts":[{"functionResponse":{"id":"b"}},{"functionResponse":{"id":"a"}},{"functionResponse":{"id":"missing"}}]}]}`)
	got := gjson.ParseBytes(ConvertGeminiRequestToGemini("gemini", raw, false))
	for path, want := range map[string]string{
		"tools.0.functionDeclarations.0.parametersJsonSchema.type":                 "object",
		"tools.0.functionDeclarations.0.parametersJsonSchema.properties.type.type": "string",
		"tools.0.functionDeclarations.0.parametersJsonSchema.default.type":         "INTEGER",
		"tools.1.function_declarations.0.parameters_json_schema.items.type":        "integer",
		"tools.1.function_declarations.1.parameters_json_schema.$ref":              "#/$defs/a",
		"contents.0.parts.0.thoughtSignature":                                      "provider-data",
		"contents.1.parts.0.functionResponse.name":                                 "two",
		"contents.1.parts.1.functionResponse.name":                                 "one",
	} {
		if got.Get(path).Str != want {
			t.Errorf("unexpected %s: %s", path, got.Get(path))
		}
	}
	for _, key := range []string{"tools.0.functionDeclarations.0.parameters", "tools.1.function_declarations.1.parameters", "contents.0.parts.1.thoughtSignature", "contents.1.parts.2.functionResponse.name"} {
		if got.Get(key).Exists() {
			t.Errorf("unexpected field %s", key)
		}
	}
	if got.Get("tools.0.functionDeclarations.0.parametersJsonSchema.properties.type.maxLength").Type != gjson.Number {
		t.Error("numeric constraint was not normalized")
	}
}
