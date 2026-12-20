package common

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// IndexOpenAIToolMessages correlates calls and outputs before building the ordered contents.
func IndexOpenAIToolMessages(arr []gjson.Result, names, responses map[string]string) {
	for _, m := range arr {
		switch m.Get("role").String() {
		case "assistant":
			tcs := m.Get("tool_calls")
			if tcs.IsArray() {
				for _, tc := range tcs.Array() {
					if tc.Get("type").String() == "function" {
						id := tc.Get("id").String()
						name := tc.Get("function.name").String()
						if id != "" && name != "" {
							names[id] = name
						}
					}
				}
			}
		case "tool":
			toolCallID := m.Get("tool_call_id").String()
			if toolCallID != "" {
				c := m.Get("content")
				responses[toolCallID] = c.Raw
			}
		}
	}
}

func openAIFunctionSchema(fn gjson.Result) (string, bool) {
	fnRaw := fn.Raw
	if fn.Get("parameters").Exists() {
		renamed, errRename := util.RenameKey(fnRaw, "parameters", "parametersJsonSchema")
		if errRename == nil {
			return renamed, true
		}
		log.Warnf("Failed to rename parameters for tool '%s': %v", fn.Get("name").String(), errRename)
	}
	var errSet error
	fnRawBytes := []byte(fnRaw)
	fnRawBytes, errSet = sjson.SetBytes(fnRawBytes, "parametersJsonSchema.type", "object")
	if errSet != nil {
		log.Warnf("Failed to set default schema type for tool '%s': %v", fn.Get("name").String(), errSet)
		return "", false
	}
	fnRawBytes, errSet = sjson.SetRawBytes(fnRawBytes, "parametersJsonSchema.properties", []byte(`{}`))
	if errSet != nil {
		log.Warnf("Failed to set default schema properties for tool '%s': %v", fn.Get("name").String(), errSet)
		return "", false
	}
	return string(fnRawBytes), true
}

// SetOpenAITools writes declarations before the built-in tools in Gemini's wire order.
func SetOpenAITools(out, rawJSON []byte, path string) []byte {
	tools := gjson.GetBytes(rawJSON, "tools")
	if tools.IsArray() {
		functionToolNode := []byte(`{}`)
		hasFunction := false
		googleSearchNodes := make([][]byte, 0)
		codeExecutionNodes := make([][]byte, 0)
		urlContextNodes := make([][]byte, 0)
		for _, t := range tools.Array() {
			if t.Get("type").String() == "function" {
				fn := t.Get("function")
				if fn.Exists() && fn.IsObject() {
					fnRaw, ok := openAIFunctionSchema(fn)
					if !ok {
						continue
					}
					fnRawBytes := []byte(fnRaw)
					fnRawBytes, _ = sjson.SetBytes(fnRawBytes, "name", util.SanitizeFunctionName(fn.Get("name").String()))
					fnRaw = string(fnRawBytes)
					fnRaw, _ = sjson.Delete(fnRaw, "strict")
					if !hasFunction {
						functionToolNode, _ = sjson.SetRawBytes(functionToolNode, "functionDeclarations", []byte("[]"))
					}
					tmp, errSet := sjson.SetRawBytes(functionToolNode, "functionDeclarations.-1", []byte(fnRaw))
					if errSet != nil {
						log.Warnf("Failed to append tool declaration for '%s': %v", fn.Get("name").String(), errSet)
						continue
					}
					functionToolNode = tmp
					hasFunction = true
				}
			}
			if gs := t.Get("google_search"); gs.Exists() {
				googleToolNode := []byte(`{}`)
				var errSet error
				googleToolNode, errSet = sjson.SetRawBytes(googleToolNode, "googleSearch", []byte(gs.Raw))
				if errSet != nil {
					log.Warnf("Failed to set googleSearch tool: %v", errSet)
					continue
				}
				googleSearchNodes = append(googleSearchNodes, googleToolNode)
			}
			if ce := t.Get("code_execution"); ce.Exists() {
				codeToolNode := []byte(`{}`)
				var errSet error
				codeToolNode, errSet = sjson.SetRawBytes(codeToolNode, "codeExecution", []byte(ce.Raw))
				if errSet != nil {
					log.Warnf("Failed to set codeExecution tool: %v", errSet)
					continue
				}
				codeExecutionNodes = append(codeExecutionNodes, codeToolNode)
			}
			if uc := t.Get("url_context"); uc.Exists() {
				urlToolNode := []byte(`{}`)
				var errSet error
				urlToolNode, errSet = sjson.SetRawBytes(urlToolNode, "urlContext", []byte(uc.Raw))
				if errSet != nil {
					log.Warnf("Failed to set urlContext tool: %v", errSet)
					continue
				}
				urlContextNodes = append(urlContextNodes, urlToolNode)
			}
		}
		if hasFunction || len(googleSearchNodes) > 0 || len(codeExecutionNodes) > 0 || len(urlContextNodes) > 0 {
			toolsNode := []byte("[]")
			if hasFunction {
				toolsNode, _ = sjson.SetRawBytes(toolsNode, "-1", functionToolNode)
			}
			for _, googleNode := range googleSearchNodes {
				toolsNode, _ = sjson.SetRawBytes(toolsNode, "-1", googleNode)
			}
			for _, codeNode := range codeExecutionNodes {
				toolsNode, _ = sjson.SetRawBytes(toolsNode, "-1", codeNode)
			}
			for _, urlNode := range urlContextNodes {
				toolsNode, _ = sjson.SetRawBytes(toolsNode, "-1", urlNode)
			}
			out, _ = sjson.SetRawBytes(out, path, toolsNode)
		}
	}
	return out
}
