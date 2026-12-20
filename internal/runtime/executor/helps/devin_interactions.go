package helps

import (
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"strings"
)

// DevinInteractionGeneration reads the translated options, falling back to the client temperature.
func DevinInteractionGeneration(root gjson.Result, originalRequest []byte) (temperature *float64, maxTokens int, thinkingLevel string, budgetTokens int) {
	genCfg := root.Get("generation_config")
	if !genCfg.Exists() {
		genCfg = root.Get("generationConfig")
	}
	if genCfg.Exists() {
		if t := genCfg.Get("temperature"); t.Exists() {
			val := t.Float()
			temperature = &val
		}
		maxTokens = int(genCfg.Get("max_output_tokens").Int())
		thinkingLevel = genCfg.Get("thinking_level").String()
		budgetTokens = int(genCfg.Get("thinking_config.thinking_budget").Int())
	}
	if temperature == nil {
		if origRoot := gjson.ParseBytes(originalRequest); origRoot.Get("temperature").Exists() {
			val := origRoot.Get("temperature").Float()
			temperature = &val
		} else if root.Get("temperature").Exists() {
			val := root.Get("temperature").Float()
			temperature = &val
		}
	}
	if maxTokens <= 0 {
		maxTokens = DevinDefaultMaxTokens
	}
	return
}

// DevinInteractionTools normalizes flat, namespaced and Gemini-style declarations in source order.
func DevinInteractionTools(root gjson.Result) []DevinTool {
	var tools []DevinTool
	toolsRes := root.Get("tools")
	if toolsRes.IsArray() {
		appendDevinTool := func(t gjson.Result) {
			name := t.Get("name").String()
			if name == "" || translatorcommon.IsDevinCodexAppAutomationUpdate("", name) {
				return
			}
			desc := t.Get("description").String()
			desc = translatorcommon.SanitizeDevinToolDescription(name, desc)
			params := t.Get("parameters").Raw
			if len(params) == 0 {
				params = t.Get("parametersJsonSchema").Raw
			}
			tools = append(tools, DevinTool{
				Name:        name,
				Description: desc,
				Parameters:  []byte(params),
			})
		}
		for _, t := range toolsRes.Array() {
			if t.Get("type").String() == "namespace" && strings.EqualFold(strings.TrimSpace(t.Get("name").String()), "mcp__codex_app") {
				children := t.Get("tools")
				if !children.Exists() || !children.IsArray() {
					children = t.Get("children")
				}
				if children.Exists() && children.IsArray() {
					for _, c := range children.Array() {
						childName := c.Get("name").String()
						if strings.EqualFold(strings.TrimSpace(childName), "automation_update") {
							continue
						}
						appendDevinTool(c)
					}
				}
				continue
			}
			if decls := t.Get("function_declarations"); decls.Exists() && decls.IsArray() {
				for _, d := range decls.Array() {
					appendDevinTool(d)
				}
				continue
			}
			if decls := t.Get("functionDeclarations"); decls.Exists() && decls.IsArray() {
				for _, d := range decls.Array() {
					appendDevinTool(d)
				}
				continue
			}
			appendDevinTool(t)
		}
	}
	return tools
}
