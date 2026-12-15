package responses

import (
	"strings"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
)

// CompatRequest records only routing and effort intent. No ID, tool data or
// borrowed string survives the inspection.
type CompatRequest struct {
	PreviousResponse bool
	Persistent       bool
	EffortUpdated    bool
}

// InspectCompatRequest runs before target-specific translations. Literal checks
// avoid parsing ordinary histories, including images. Escaped JSON keys and
// values always take the structural path.
func InspectCompatRequest(body []byte) (intent CompatRequest) {
	raw := unsafe.String(unsafe.SliceData(body), len(body))
	escaped := util.ContainsRequestToken(body, `\u00`)
	if escaped || util.ContainsRequestToken(body, `"previous_response_id"`) {
		intent.PreviousResponse = strings.TrimSpace(gjson.Get(raw, "previous_response_id").Str) != ""
	}
	if escaped || util.ContainsRequestToken(body, `"24h"`) {
		intent.Persistent = gjson.Get(raw, "reasoning.experimental.persistent.deadline").Str == "24h"
	}
	if intent.Persistent || !escaped && !util.ContainsRequestToken(body, `"configuration_update"`) {
		return intent
	}
	input := gjson.Get(raw, "input")
	if input.IsArray() {
		input.ForEach(func(_, item gjson.Result) bool {
			if item.Get("type").Str == "configuration_update" {
				update := item.Get("reasoning")
				intent.Persistent = update.Get("experimental.persistent.deadline").Str == "24h"
				intent.EffortUpdated = intent.EffortUpdated || strings.TrimSpace(update.Get("effort").Str) != ""
			}
			return !intent.Persistent
		})
	}
	return intent
}

// HasPersistentDeadline excludes stored parents that have no deadline of their own.
func HasPersistentDeadline(body []byte) bool {
	return InspectCompatRequest(body).Persistent
}
