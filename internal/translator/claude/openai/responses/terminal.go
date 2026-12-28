package responses

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/managementdiag"
	translatorcommon "github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// A policy stop is a delivered, incomplete response, even when it has
// partial output. response.error is reserved for actual upstream failures.
func (st *claudeToResponsesState) observeStop(delta gjson.Result) {
	reason := delta.Get("stop_reason").Str
	if reason == "" {
		return
	}
	st.incomplete = nil
	switch translatorcommon.ClaudeIncompleteReason(reason) {
	case "max_output_tokens":
		st.incomplete = []byte(`{"reason":"max_output_tokens"}`)
	case "content_filter":
		st.incomplete = []byte(`{"reason":"content_filter"}`)
		details := delta.Get("stop_details")
		for _, key := range []string{"category", "explanation"} {
			// Never forward the unbounded provider payload or internal fields.
			if value := details.Get(key).Str; value != "" && len(value) <= 4096 {
				text, _ := managementdiag.ProcessText(value, managementdiag.DetailLevelSafe, 1024)
				if text != "" {
					st.incomplete, _ = sjson.SetBytes(st.incomplete, key, text)
				}
			}
		}
	}
}

func (st *claudeToResponsesState) terminalState() (event, status string, details []byte) {
	if len(st.incomplete) > 0 {
		return "response.incomplete", "incomplete", st.incomplete
	}
	return "response.completed", "completed", nil
}
