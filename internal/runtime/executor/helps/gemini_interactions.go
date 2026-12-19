package helps

import (
	"strconv"

	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// SanitizeGeminiInteractionsToolSchemas checks each schema in its own resource
// scope and leaves the rest of the request, including media, untouched.
func SanitizeGeminiInteractionsToolSchemas(body []byte) []byte {
	clean := func(decl gjson.Result, prefix string) {
		for _, key := range []string{"parameters", "parametersJsonSchema", "parameters_json_schema"} {
			if schema := decl.Get(key); schema.IsObject() {
				if raw := translatorcommon.StripInteractionsSchemaRefs(schema.Raw); raw != schema.Raw {
					body, _ = sjson.SetRawBytes(body, prefix+key, []byte(raw))
				}
			}
		}
	}
	tools := gjson.GetBytes(body, "tools")
	if !tools.IsArray() {
		return body
	}
	for i, tool := range tools.Array() {
		prefix := "tools." + strconv.Itoa(i) + "."
		clean(tool, prefix)
		for _, key := range []string{"functionDeclarations", "function_declarations"} {
			decls := tool.Get(key)
			if !decls.IsArray() {
				continue
			}
			for j, decl := range decls.Array() {
				clean(decl, prefix+key+"."+strconv.Itoa(j)+".")
			}
		}
	}
	return body
}
