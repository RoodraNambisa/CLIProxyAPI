package openai

import (
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// In managed mode a turn's instructions are a one-turn override. The executor
// retrieves the baseline only after selecting the credential.
func inheritResponseInstructions(current, previous []byte) []byte {
	if gjson.GetBytes(current, "instructions").Exists() {
		return current
	}
	instructions := gjson.GetBytes(previous, "instructions")
	if !instructions.Exists() || gjson.GetBytes(current, "client_metadata.cpa_session_instructions").Exists() || gjson.GetBytes(previous, "client_metadata.cpa_session_instructions").Exists() {
		return current
	}
	updated, _ := sjson.SetRawBytes(current, "instructions", []byte(instructions.Raw))
	return updated
}
