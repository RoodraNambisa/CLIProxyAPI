package interactions

import (
	"testing"

	"github.com/tidwall/gjson"
)

func TestConvertGeminiRequestToInteractionsToolConfig(t *testing.T) {
	tests := []struct {
		name            string
		payload         string
		wantChoiceRaw   string
		wantChoiceEmpty bool
		wantTemp        float64
		checkTemp       bool
	}{
		{
			name:          "AUTO string mode",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":"AUTO"}}}`,
			wantChoiceRaw: `"auto"`,
		},
		{
			name:          "ANY string mode",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":"ANY"}}}`,
			wantChoiceRaw: `"any"`,
		},
		{
			name:          "NONE string mode",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":"NONE"}}}`,
			wantChoiceRaw: `"none"`,
		},
		{
			name:          "VALIDATED string mode with whitespace",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":" validated "}}}`,
			wantChoiceRaw: `"validated"`,
		},
		{
			name:          "ProtoJSON integer mode 1 (AUTO)",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":1}}}`,
			wantChoiceRaw: `"auto"`,
		},
		{
			name:          "ProtoJSON integer mode 2 (ANY)",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":2}}}`,
			wantChoiceRaw: `"any"`,
		},
		{
			name:          "ProtoJSON integer mode 3 (NONE)",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":3}}}`,
			wantChoiceRaw: `"none"`,
		},
		{
			name:          "ProtoJSON integer mode 4 (VALIDATED)",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":4}}}`,
			wantChoiceRaw: `"validated"`,
		},
		{
			name:          "ANY with allowedFunctionNames",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["getWeather"," searchDocs ","",123]}}}`,
			wantChoiceRaw: `{"allowed_tools":{"mode":"any","tools":["getWeather","searchDocs"]}}`,
		},
		{
			name:          "VALIDATED with snake_case tool_config and allowed_function_names",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"tool_config":{"function_calling_config":{"mode":"VALIDATED","allowed_function_names":["toolA","toolB"]}}}`,
			wantChoiceRaw: `{"allowed_tools":{"mode":"validated","tools":["toolA","toolB"]}}`,
		},
		{
			name:          "mixed camel/snake path AUTO with whitelist",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"function_calling_config":{"mode":"AUTO","allowed_function_names":["readFile"]}}}`,
			wantChoiceRaw: `{"allowed_tools":{"mode":"auto","tools":["readFile"]}}`,
		},
		{
			name:          "mixed snake/camel path NONE ignores whitelist",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"tool_config":{"functionCallingConfig":{"mode":"NONE","allowedFunctionNames":["readFile"]}}}`,
			wantChoiceRaw: `"none"`,
		},
		{
			name:            "MODE_UNSPECIFIED without whitelist omits tool_choice",
			payload:         `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":"MODE_UNSPECIFIED"}}}`,
			wantChoiceEmpty: true,
		},
		{
			name:            "numeric 0 without whitelist omits tool_choice",
			payload:         `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":0}}}`,
			wantChoiceEmpty: true,
		},
		{
			name:          "omitted mode with whitelist defaults to auto",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"allowedFunctionNames":["lookup"]}}}`,
			wantChoiceRaw: `{"allowed_tools":{"mode":"auto","tools":["lookup"]}}`,
		},
		{
			name:          "MODE_UNSPECIFIED with whitelist defaults to auto",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":"MODE_UNSPECIFIED","allowedFunctionNames":["lookup"]}}}`,
			wantChoiceRaw: `{"allowed_tools":{"mode":"auto","tools":["lookup"]}}`,
		},
		{
			name:            "unknown mode with whitelist does not infer mode",
			payload:         `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":"UNKNOWN_MODE","allowedFunctionNames":["lookup"]}}}`,
			wantChoiceEmpty: true,
		},
		{
			name:            "non-integer numeric mode is rejected",
			payload:         `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":2.5}}}`,
			wantChoiceEmpty: true,
		},
		{
			name:          "empty whitelist falls back to plain mode string",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"toolConfig":{"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["", "   "]}}}`,
			wantChoiceRaw: `"any"`,
		},
		{
			name:          "native toolConfig overrides existing generationConfig.toolChoice while preserving sibling fields",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"generationConfig":{"temperature":0.4,"toolChoice":"none"},"toolConfig":{"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["lookup"]}}}`,
			wantChoiceRaw: `{"allowed_tools":{"mode":"any","tools":["lookup"]}}`,
			wantTemp:      0.4,
			checkTemp:     true,
		},
		{
			name:          "unspecified toolConfig preserves existing generationConfig.toolChoice",
			payload:       `{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"generationConfig":{"temperature":0.7,"toolChoice":"none"},"toolConfig":{"functionCallingConfig":{"mode":"MODE_UNSPECIFIED"}}}`,
			wantChoiceRaw: `"none"`,
			wantTemp:      0.7,
			checkTemp:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := ConvertGeminiRequestToInteractions("gemini-3.5-flash", []byte(tt.payload), false)
			got := gjson.GetBytes(out, "generation_config.tool_choice")
			if tt.wantChoiceEmpty {
				if got.Exists() {
					t.Fatalf("generation_config.tool_choice = %s, want omitted. Output: %s", got.Raw, string(out))
				}
			} else if got.Raw != tt.wantChoiceRaw {
				t.Fatalf("generation_config.tool_choice = %s, want %s. Output: %s", got.Raw, tt.wantChoiceRaw, string(out))
			}
			if tt.checkTemp {
				if temp := gjson.GetBytes(out, "generation_config.temperature").Float(); temp != tt.wantTemp {
					t.Fatalf("generation_config.temperature = %v, want %v. Output: %s", temp, tt.wantTemp, string(out))
				}
			}
		})
	}
}

func TestConvertInteractionsRequestToGeminiToolChoiceConfig(t *testing.T) {
	tests := []struct {
		name          string
		payload       string
		wantMode      string
		wantAllowed   []string
		wantDeclNames []string
		checkDecls    bool
		wantHasSearch bool
	}{
		{
			name:     "string validated mode",
			payload:  `{"model":"gemini-3.5-flash","generation_config":{"tool_choice":"validated"},"input":"hi"}`,
			wantMode: "VALIDATED",
		},
		{
			name:        "allowed_tools any with multiple tools",
			payload:     `{"model":"gemini-3.5-flash","generation_config":{"tool_choice":{"allowed_tools":{"mode":"any","tools":["toolA","toolB"]}}},"input":"hi"}`,
			wantMode:    "ANY",
			wantAllowed: []string{"toolA", "toolB"},
		},
		{
			name:        "camelCase allowedTools validated",
			payload:     `{"model":"gemini-3.5-flash","tool_choice":{"allowedTools":{"mode":"validated","tools":["toolA"]}},"input":"hi"}`,
			wantMode:    "VALIDATED",
			wantAllowed: []string{"toolA"},
		},
		{
			name:     "allowed_tools none drops whitelist",
			payload:  `{"model":"gemini-3.5-flash","generation_config":{"tool_choice":{"allowed_tools":{"mode":"none","tools":["toolA"]}}},"input":"hi"}`,
			wantMode: "NONE",
		},
		{
			name:          "allowed_tools auto filters functionDeclarations and strips unauthorized builtin tools",
			payload:       `{"model":"gemini-3.5-flash","tools":[{"type":"google_search"},{"type":"function","name":"toolA","parameters":{"type":"object"}},{"type":"function","name":"toolB","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"auto","tools":["toolA"]}}},"input":"hi"}`,
			wantMode:      "AUTO",
			wantDeclNames: []string{"toolA"},
			checkDecls:    true,
			wantHasSearch: false,
		},
		{
			name:          "allowed_tools auto with zero matches fails closed to NONE",
			payload:       `{"model":"gemini-3.5-flash","tools":[{"type":"function","name":"toolB","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"auto","tools":["missingTool"]}}},"input":"hi"}`,
			wantMode:      "NONE",
			wantDeclNames: nil,
			checkDecls:    true,
		},
		{
			name:          "allowed_tools auto with empty tools fails closed to NONE",
			payload:       `{"model":"gemini-3.5-flash","tools":[{"type":"function","name":"toolA","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"auto","tools":[]}}},"input":"hi"}`,
			wantMode:      "NONE",
			wantDeclNames: nil,
			checkDecls:    true,
		},
		{
			name:          "allowed_tools auto with url_context strips unauthorized google_search",
			payload:       `{"model":"gemini-3.5-flash","tools":[{"type":"google_search"},{"type":"url_context"}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"auto","tools":["url_context"]}}},"input":"hi"}`,
			wantMode:      "",
			wantDeclNames: nil,
			checkDecls:    true,
			wantHasSearch: false,
		},
		{
			name:          "allowed_tools any with function only strips unauthorized google_search",
			payload:       `{"model":"gemini-3.5-flash","tools":[{"type":"google_search"},{"type":"function","name":"toolA","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"any","tools":["toolA"]}}},"input":"hi"}`,
			wantMode:      "ANY",
			wantAllowed:   []string{"toolA"},
			wantDeclNames: []string{"toolA"},
			checkDecls:    true,
			wantHasSearch: false,
		},
		{
			name:        "top-level tool_choice takes precedence over generation_config.tool_choice",
			payload:     `{"model":"gemini-3.5-flash","tool_choice":{"allowed_tools":{"mode":"any","tools":["primary"]}},"generation_config":{"tool_choice":"none"},"input":"hi"}`,
			wantMode:    "ANY",
			wantAllowed: []string{"primary"},
		},
		{
			name:        "legacy OpenAI function object compatibility preserved",
			payload:     `{"model":"gemini-3.5-flash","tool_choice":{"type":"function","function":{"name":"lookup"}},"input":"hi"}`,
			wantMode:    "ANY",
			wantAllowed: []string{"lookup"},
		},
		{
			name:        "legacy Claude tool object compatibility preserved",
			payload:     `{"model":"gemini-3.5-flash","tool_choice":{"type":"tool","name":"search"},"input":"hi"}`,
			wantMode:    "ANY",
			wantAllowed: []string{"search"},
		},
		{
			name:          "allowed_tools any with built-in tool only omits functionCallingConfig",
			payload:       `{"model":"gemini-3.5-flash","tools":[{"type":"google_search"}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"any","tools":["google_search"]}}},"input":"hi"}`,
			wantMode:      "",
			wantDeclNames: nil,
			checkDecls:    true,
			wantHasSearch: true,
		},
		{
			name:          "allowed_tools any with mixed built-in and function keeps only function in allowedFunctionNames",
			payload:       `{"model":"gemini-3.5-flash","tools":[{"type":"google_search"},{"type":"function","name":"toolA","parameters":{"type":"object"}},{"type":"function","name":"toolB","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"any","tools":["google_search","toolA"]}}},"input":"hi"}`,
			wantMode:      "ANY",
			wantAllowed:   []string{"toolA"},
			wantDeclNames: []string{"toolA", "toolB"},
			checkDecls:    true,
			wantHasSearch: true,
		},
		{
			name:          "allowed_tools auto with mixed built-in and function filters functions and preserves built-in",
			payload:       `{"model":"gemini-3.5-flash","tools":[{"type":"google_search"},{"type":"function","name":"toolA","parameters":{"type":"object"}},{"type":"function","name":"toolB","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"auto","tools":["google_search","toolA"]}}},"input":"hi"}`,
			wantMode:      "AUTO",
			wantDeclNames: []string{"toolA"},
			checkDecls:    true,
			wantHasSearch: true,
		},
		{
			name:          "allowed_tools auto with built-in only strips disallowed functions and keeps built-in",
			payload:       `{"model":"gemini-3.5-flash","tools":[{"type":"google_search"},{"type":"function","name":"toolA","parameters":{"type":"object"}}],"generation_config":{"tool_choice":{"allowed_tools":{"mode":"auto","tools":["google_search"]}}},"input":"hi"}`,
			wantMode:      "",
			wantDeclNames: nil,
			checkDecls:    true,
			wantHasSearch: true,
		},
		{
			name:     "unknown allowed_tools mode is ignored",
			payload:  `{"model":"gemini-3.5-flash","generation_config":{"tool_choice":{"allowed_tools":{"mode":"bogus","tools":["toolA"]}}},"input":"hi"}`,
			wantMode: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := ConvertInteractionsRequestToGemini("gemini-3.5-flash", []byte(tt.payload), false)
			if gjson.GetBytes(out, "generationConfig.toolChoice").Exists() {
				t.Fatalf("generationConfig.toolChoice must not remain. Output: %s", string(out))
			}
			gotMode := gjson.GetBytes(out, "toolConfig.functionCallingConfig.mode").String()
			if gotMode != tt.wantMode {
				t.Fatalf("toolConfig.functionCallingConfig.mode = %q, want %q. Output: %s", gotMode, tt.wantMode, string(out))
			}
			allowedNode := gjson.GetBytes(out, "toolConfig.functionCallingConfig.allowedFunctionNames")
			if len(tt.wantAllowed) == 0 {
				if allowedNode.Exists() {
					t.Fatalf("allowedFunctionNames = %s, want omitted. Output: %s", allowedNode.Raw, string(out))
				}
			} else {
				arr := allowedNode.Array()
				if len(arr) != len(tt.wantAllowed) {
					t.Fatalf("allowedFunctionNames len = %d, want %d. Output: %s", len(arr), len(tt.wantAllowed), string(out))
				}
				for i, want := range tt.wantAllowed {
					if arr[i].String() != want {
						t.Fatalf("allowedFunctionNames[%d] = %q, want %q", i, arr[i].String(), want)
					}
				}
			}
			if tt.checkDecls {
				var gotDecls []string
				hasSearch := false
				gjson.GetBytes(out, "tools").ForEach(func(_, entry gjson.Result) bool {
					if entry.Get("googleSearch").Exists() {
						hasSearch = true
					}
					entry.Get("functionDeclarations").ForEach(func(_, decl gjson.Result) bool {
						gotDecls = append(gotDecls, decl.Get("name").String())
						return true
					})
					return true
				})
				if len(gotDecls) != len(tt.wantDeclNames) {
					t.Fatalf("functionDeclarations = %v, want %v. Output: %s", gotDecls, tt.wantDeclNames, string(out))
				}
				for i, want := range tt.wantDeclNames {
					if gotDecls[i] != want {
						t.Fatalf("functionDeclarations[%d] = %q, want %q", i, gotDecls[i], want)
					}
				}
				if hasSearch != tt.wantHasSearch {
					t.Fatalf("hasSearch = %v, want %v. Output: %s", hasSearch, tt.wantHasSearch, string(out))
				}
			}
		})
	}

	t.Run("allowed_tools preserves whitelisted file_search google_maps computer_use and url_context", func(t *testing.T) {
		payload := []byte(`{
			"model": "gemini-3.5-flash",
			"tools": [
				{"type": "google_search"},
				{"type": "file_search", "file_search_store_names": ["fileSearchStores/s1"], "top_k": 5},
				{"type": "google_maps", "enable_widget": true},
				{"type": "computer_use", "environment": "browser", "excluded_predefined_functions": ["drag"]},
				{"type": "url_context"}
			],
			"generation_config": {
				"tool_choice": {
					"allowed_tools": {"mode": "any", "tools": ["file_search", "url_context"]}
				}
			},
			"input": "Find the document"
		}`)
		out := ConvertInteractionsRequestToGemini("gemini-3.5-flash", payload, false)
		if gjson.GetBytes(out, "toolConfig.functionCallingConfig.mode").Exists() {
			t.Fatalf("expected no functionCallingConfig mode for built-in only whitelist, got: %s", string(out))
		}
		toolsArr := gjson.GetBytes(out, "tools").Array()
		if len(toolsArr) != 2 {
			t.Fatalf("tools len = %d, want 2 (fileSearch + urlContext). Output: %s", len(toolsArr), string(out))
		}
		if toolsArr[0].Get("type").String() != "file_search" || toolsArr[0].Get("file_search_store_names.0").String() != "fileSearchStores/s1" {
			t.Fatalf("tools[0] = %s, want retained file_search tool with store names", toolsArr[0].Raw)
		}
		if !toolsArr[1].Get("urlContext").Exists() {
			t.Fatalf("tools[1] = %s, want urlContext", toolsArr[1].Raw)
		}
	})
}

func TestGeminiInteractionsToolConfigRoundTrip(t *testing.T) {
	for _, mode := range []string{"ANY", "VALIDATED"} {
		t.Run(mode, func(t *testing.T) {
			orig := []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"tools":[{"functionDeclarations":[{"name":"alpha","parameters":{"type":"object"}},{"name":"beta","parameters":{"type":"object"}}]}],"toolConfig":{"functionCallingConfig":{"mode":"` + mode + `","allowedFunctionNames":["alpha","beta"]}}}`)
			inter := ConvertGeminiRequestToInteractions("gemini-3.5-flash", orig, false)
			back := ConvertInteractionsRequestToGemini("gemini-3.5-flash", inter, false)
			if got := gjson.GetBytes(back, "toolConfig.functionCallingConfig.mode").String(); got != mode {
				t.Fatalf("round-trip mode = %q, want %q. Output: %s", got, mode, string(back))
			}
			allowed := gjson.GetBytes(back, "toolConfig.functionCallingConfig.allowedFunctionNames").Array()
			if len(allowed) != 2 || allowed[0].String() != "alpha" || allowed[1].String() != "beta" {
				t.Fatalf("round-trip allowedFunctionNames = %s, want [alpha beta]", gjson.GetBytes(back, "toolConfig.functionCallingConfig.allowedFunctionNames").Raw)
			}
			if gjson.GetBytes(back, "generationConfig.toolChoice").Exists() {
				t.Fatalf("generationConfig.toolChoice leaked in round-trip: %s", string(back))
			}
		})
	}
}

func TestConvertInteractionsRequestToGemini_FunctionParametersJsonSchema_Issue9166(t *testing.T) {
	t.Run("maps Interactions function parameters to Gemini parametersJsonSchema preserving valid local $ref and $defs", func(t *testing.T) {
		validSchema := `{"type":"object","properties":{"item":{"$ref":"#/$defs/Item"}},"$defs":{"Item":{"type":"object","properties":{"id":{"type":"string"}}}}}`
		input := []byte(`{"model":"gemini-4-hydrogen","input":"hi","tools":[{"type":"function","name":"create_item","description":"Create an item","parameters":` + validSchema + `}]}`)

		out := ConvertInteractionsRequestToGemini("gemini-4-hydrogen", input, false)
		decl := gjson.GetBytes(out, "tools.0.functionDeclarations.0")
		if decl.Get("parameters").Exists() {
			t.Fatalf("expected mutually-exclusive Protobuf parameters omitted, got: %s", decl.Raw)
		}
		gotSchema := decl.Get("parametersJsonSchema")
		if !gotSchema.Exists() {
			t.Fatalf("expected parametersJsonSchema, got: %s", decl.Raw)
		}
		if gotSchema.Raw != validSchema {
			t.Fatalf("parametersJsonSchema mutated valid local $ref/$defs:\ngot:  %s\nwant: %s", gotSchema.Raw, validSchema)
		}
	})

	t.Run("strips dangling $ref and empty $defs on Interactions function tool", func(t *testing.T) {
		input := []byte(`{"model":"gemini-4-hydrogen","input":"hi","tools":[{"type":"function","name":"mcp__codex_app__automation_update","description":"Manage automations","parameters":{"type":"object","properties":{},"oneOf":[{"$ref":"#/$defs/__schema0"},{"$ref":"#/$defs/__schema3"}],"$defs":{}}}]}`)

		out := ConvertInteractionsRequestToGemini("gemini-4-hydrogen", input, false)
		decl := gjson.GetBytes(out, "tools.0.functionDeclarations.0")
		if decl.Get("parameters").Exists() {
			t.Fatalf("expected parameters omitted, got: %s", decl.Raw)
		}
		schema := decl.Get("parametersJsonSchema")
		if !schema.Exists() || schema.Get("type").String() != "object" {
			t.Fatalf("expected object parametersJsonSchema, got: %s", decl.Raw)
		}
		if schema.Get("oneOf").Exists() || schema.Get("$defs").Exists() {
			t.Fatalf("dangling oneOf/$defs leaked: %s", schema.Raw)
		}
	})

	t.Run("normalizes functionDeclarations and function_declarations passthrough and mixed tools array", func(t *testing.T) {
		validSchema := `{"type":"object","properties":{"item":{"$ref":"#/$defs/Item"}},"$defs":{"Item":{"type":"string"}}}`
		input := []byte(`{"model":"gemini-4-hydrogen","input":"hi","tools":[{"functionDeclarations":[{"name":"camel_fn","parameters":` + validSchema + `}],"googleSearch":{}},{"function_declarations":[{"name":"snake_fn","parameters":{"type":"object","properties":{},"oneOf":[{"$ref":"#/$defs/__schema0"}],"$defs":{}}}]},{"type":"url_context"}]}`)

		out := ConvertInteractionsRequestToGemini("gemini-4-hydrogen", input, false)
		tools := gjson.GetBytes(out, "tools").Array()
		if len(tools) != 3 {
			t.Fatalf("tools len = %d, want 3; out=%s", len(tools), string(out))
		}
		camelDecl := tools[0].Get("functionDeclarations.0")
		if camelDecl.Get("parameters").Exists() || camelDecl.Get("parametersJsonSchema").Raw != validSchema {
			t.Fatalf("camel_fn declaration mismatch: %s", camelDecl.Raw)
		}
		if !tools[0].Get("googleSearch").Exists() {
			t.Fatalf("composite googleSearch lost on tools[0]: %s", tools[0].Raw)
		}
		snakeDecl := tools[1].Get("functionDeclarations.0")
		if snakeDecl.Get("parameters").Exists() || snakeDecl.Get("parametersJsonSchema.oneOf").Exists() || snakeDecl.Get("parametersJsonSchema.$defs").Exists() {
			t.Fatalf("snake_fn declaration mismatch: %s", snakeDecl.Raw)
		}
		if !tools[2].Get("urlContext").Exists() {
			t.Fatalf("trailing url_context not normalized: %s", tools[2].Raw)
		}
	})

	t.Run("Gemini to Interactions strips dangling $ref while preserving valid local $ref/$defs", func(t *testing.T) {
		validSchema := `{"type":"object","properties":{"item":{"$ref":"#/$defs/Item"}},"$defs":{"Item":{"type":"string"}}}`
		input := []byte(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"tools":[{"functionDeclarations":[{"name":"valid_fn","parameters_json_schema":` + validSchema + `},{"name":"broken_fn","parameters":{"type":"object","properties":{},"oneOf":[{"$ref":"#/$defs/__schema0"}],"$defs":{}}}]}]}`)

		out := ConvertGeminiRequestToInteractions("gemini-4-hydrogen", input, false)
		if got := gjson.GetBytes(out, "tools.0.parameters").Raw; got != validSchema {
			t.Fatalf("valid_fn parameters = %s, want %s", got, validSchema)
		}
		broken := gjson.GetBytes(out, "tools.1.parameters")
		if broken.Get("oneOf").Exists() || broken.Get("$defs").Exists() || broken.Get("type").String() != "object" {
			t.Fatalf("broken_fn parameters not cleaned: %s", broken.Raw)
		}
	})

	t.Run("preserves native Protobuf Schema passthrough on functionDeclarations while normalizing hybrid and numeric schemas", func(t *testing.T) {
		input := []byte(`{"model":"gemini-4-hydrogen","input":"hi","tools":[{"functionDeclarations":[{"name":"proto_fn","parameters":{"type":"OBJECT","properties":{"q":{"type":"STRING","nullable":true}}}},{"name":"hybrid_fn","parameters":{"type":"OBJECT","properties":{"item":{"$ref":"#/$defs/Item"}},"$defs":{"Item":{"type":"STRING"}}}},{"name":"numeric_dangling_fn","parameters":{"type":6,"properties":{"q":{"type":1,"minLength":"3"}},"oneOf":[{"$ref":"#/$defs/__schema0"}],"$defs":{}}}]}]}`)

		out := ConvertInteractionsRequestToGemini("gemini-4-hydrogen", input, false)
		decls := gjson.GetBytes(out, "tools.0.functionDeclarations").Array()
		if len(decls) != 3 {
			t.Fatalf("decls len = %d, want 3; out=%s", len(decls), string(out))
		}
		if decls[0].Get("parametersJsonSchema").Exists() || decls[0].Get("parameters.type").String() != "OBJECT" || !decls[0].Get("parameters.properties.q.nullable").Bool() {
			t.Fatalf("pure Protobuf functionDeclaration should stay on parameters: %s", decls[0].Raw)
		}
		if decls[1].Get("parameters").Exists() || decls[1].Get("parametersJsonSchema.type").String() != "object" || decls[1].Get("parametersJsonSchema.$defs.Item.type").String() != "string" {
			t.Fatalf("hybrid declaration should normalize uppercase types on parametersJsonSchema: %s", decls[1].Raw)
		}
		p2 := decls[2].Get("parametersJsonSchema")
		if decls[2].Get("parameters").Exists() || p2.Get("type").String() != "object" || p2.Get("properties.q.type").String() != "string" || p2.Get("properties.q.minLength").Int() != 3 || p2.Get("oneOf").Exists() || p2.Get("$defs").Exists() {
			t.Fatalf("numeric + dangling ref declaration not normalized cleanly: %s", decls[2].Raw)
		}
	})

	t.Run("skips explicit null parameter carriers and detects exclusiveMinimum/type-array hybrid schemas", func(t *testing.T) {
		input := []byte(`{"model":"gemini-4-hydrogen","input":"hi","tools":[{"functionDeclarations":[{"name":"proto_with_null_pjs","parameters":{"type":"OBJECT","properties":{"q":{"type":"STRING"}}},"parametersJsonSchema":null},{"name":"hybrid_json_constraints","parameters":{"type":"OBJECT","properties":{"amount":{"type":"NUMBER","exclusiveMinimum":0},"id":{"type":["string","null"]}}}}]}]}`)

		out := ConvertInteractionsRequestToGemini("gemini-4-hydrogen", input, false)
		decls := gjson.GetBytes(out, "tools.0.functionDeclarations").Array()
		if len(decls) != 2 {
			t.Fatalf("decls len = %d, want 2; out=%s", len(decls), string(out))
		}
		if decls[0].Get("parametersJsonSchema").Exists() || decls[0].Get("parameters.type").String() != "OBJECT" {
			t.Fatalf("explicit null parametersJsonSchema must not drop valid Protobuf parameters: %s", decls[0].Raw)
		}
		if decls[1].Get("parameters").Exists() || decls[1].Get("parametersJsonSchema.type").String() != "object" || decls[1].Get("parametersJsonSchema.properties.amount.type").String() != "number" {
			t.Fatalf("hybrid exclusiveMinimum/type-array declaration must normalize onto parametersJsonSchema: %s", decls[1].Raw)
		}
	})

	t.Run("strips Interactions type discriminator from function_declarations and functionDeclarations wrappers", func(t *testing.T) {
		input := []byte(`{"model":"gemini-4-hydrogen","input":"hi","tools":[{"type":"function","function_declarations":[{"name":"snake_wrapped","parameters":{"type":"object"}}]},{"type":"function","functionDeclarations":[{"name":"camel_wrapped","parameters":{"type":"object"}}]}]}`)

		out := ConvertInteractionsRequestToGemini("gemini-4-hydrogen", input, false)
		tools := gjson.GetBytes(out, "tools").Array()
		if len(tools) != 2 {
			t.Fatalf("tools len = %d, want 2; out=%s", len(tools), string(out))
		}
		for i, tool := range tools {
			if tool.Get("type").Exists() {
				t.Fatalf("tools[%d] leaked Interactions type discriminator: %s", i, tool.Raw)
			}
			if !tool.Get("functionDeclarations.0.parametersJsonSchema").Exists() {
				t.Fatalf("tools[%d] missing parametersJsonSchema: %s", i, tool.Raw)
			}
		}
	})

	t.Run("preserves Vertex Protobuf Schema with additionalProperties and falls back to camelCase builtin tool config when snake_case is null", func(t *testing.T) {
		input := []byte(`{"model":"gemini-4-hydrogen","input":"hi","tools":[{"functionDeclarations":[{"name":"vertex_proto","parameters":{"type":"OBJECT","additionalProperties":false,"properties":{"q":{"type":"STRING","nullable":true}}}}]},{"type":"google_search","google_search":null,"googleSearch":{"mode":"search"}}]}`)

		out := ConvertInteractionsRequestToGemini("gemini-4-hydrogen", input, false)
		decl := gjson.GetBytes(out, "tools.0.functionDeclarations.0")
		if decl.Get("parametersJsonSchema").Exists() || decl.Get("parameters.type").String() != "OBJECT" || !decl.Get("parameters.properties.q.nullable").Bool() {
			t.Fatalf("Vertex Protobuf schema with additionalProperties should stay on parameters: %s", decl.Raw)
		}
		if got := gjson.GetBytes(out, "tools.1.googleSearch.mode").String(); got != "search" {
			t.Fatalf("googleSearch fallback mode = %q, want search; out=%s", got, string(out))
		}
	})
}
