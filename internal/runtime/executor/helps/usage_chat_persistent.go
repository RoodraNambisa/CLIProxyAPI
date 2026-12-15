package helps

import (
	"bytes"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

// SetCompatChatRequest records the literal extension used by some compatible
// Chat providers. A plain "disabled" on this endpoint has no Codex semantics.
func (r *UsageReporter) SetCompatChatRequest(req core.Request, opts core.Options, body []byte, transport usage.Transport) {
	r.SetRequestServiceTierFromPayload(body)
	source := opts.OriginalRequest
	if len(source) == 0 {
		source = req.Payload
	}
	if r.effort != "persistent" && (sameUsageBody(source, body) || !util.ContainsRequestToken(source, `"persistent"`) && !util.ContainsRequestToken(source, `\u00`)) {
		return
	}
	r.SetCodexClientRequest(req, opts, transport)
	r.persistent.Outbound = persistentEffort(r.effort, false)
}

func (r *UsageReporter) HasPersistentControls() bool {
	return r != nil && (r.persistent.Client != usage.PersistentUnset || r.persistent.Outbound != usage.PersistentUnset)
}

// ObserveCompatChatEffort accepts only the top-level Chat parameter. Never
// search inside choices, generated content, tool results or extension metadata.
func (r *UsageReporter) ObserveCompatChatEffort(data []byte) {
	if !r.HasPersistentControls() || !util.JSONMayContainAnyField(data, "reasoning_effort") {
		return
	}
	effort := usage.ParseEffort(codexUsagePath(bytes.TrimSpace(data), "reasoning_effort"))
	if effort == usage.EffortUnset || !gjson.ValidBytes(data) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.published {
		return
	}
	r.responseExecution.ResponseEffort = effort
	r.responseProtocol = persistentEffort(effort.String(), false)
}
