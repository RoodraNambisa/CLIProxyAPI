package openai

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// In managed mode a turn's instructions are a one-turn override. The executor
// retrieves the baseline only after selecting the credential.
func inheritResponseInstructions(current, previous []byte) []byte {
	if gjson.Get(websocketTranscriptView(current), "instructions").Exists() {
		return current
	}
	if len(previous) >= 16<<10 && !util.JSONMayContainAnyField(previous, "instructions") {
		return current
	}
	instructions := gjson.Get(websocketTranscriptView(previous), "instructions")
	if !instructions.Exists() || sessionInstructionsField(current).Exists() || sessionInstructionsField(previous).Exists() {
		return current
	}
	updated, _ := sjson.SetRawBytes(current, "instructions", []byte(instructions.Raw))
	return updated
}

// Session-instruction overrides may not be inherited by another turn.
// Use the same path to check managed mode and to compare branch defaults.
func sessionInstructionsField(raw []byte) gjson.Result {
	if len(raw) >= 16<<10 && !util.JSONMayContainAnyField(raw, "cpa_session_instructions") {
		return gjson.Result{}
	}
	return gjson.Get(websocketTranscriptView(raw), "client_metadata.cpa_session_instructions")
}
