package helps

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// VertexStreamingArguments preserves the protobuf field spelling already used
// by a native client. Only formats able to represent deltas opt in.
func VertexStreamingArguments(body []byte, a *auth.Auth, format translator.Format) []byte {
	if a == nil || (format != translator.FormatGemini && format != translator.FormatOpenAIResponse) {
		return body
	}
	enabled, _ := a.Metadata["stream_function_call_arguments"].(bool)
	if !enabled && a.Attributes["stream_function_call_arguments"] != "true" {
		return body
	}
	for _, tool := range gjson.GetBytes(body, "tools").Array() {
		if !tool.Get("functionDeclarations.0").Exists() && !tool.Get("function_declarations.0").Exists() {
			continue
		}
		root := "toolConfig"
		if gjson.GetBytes(body, "tool_config").Exists() {
			root = "tool_config"
		}
		path := root + ".functionCallingConfig"
		if gjson.GetBytes(body, root+".function_calling_config").Exists() {
			path = root + ".function_calling_config"
		}
		field := ".streamFunctionCallArguments"
		if gjson.GetBytes(body, path+".stream_function_call_arguments").Exists() || strings.HasSuffix(path, ".function_calling_config") && !gjson.GetBytes(body, path+field).Exists() {
			field = ".stream_function_call_arguments"
		}
		result, err := sjson.SetBytes(body, path+field, true)
		if err == nil {
			return result
		}
		break
	}
	return body
}
