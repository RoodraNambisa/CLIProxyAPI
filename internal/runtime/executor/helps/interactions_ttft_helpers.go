package helps

import "github.com/tidwall/gjson"

func interactionsContentHasSubstantivePayload(node gjson.Result) bool {
	if !node.Exists() || node.Type == gjson.Null {
		return false
	}
	if node.Type == gjson.String {
		return len(node.String()) > 0
	}
	if node.IsObject() {
		for _, key := range []string{"text", "data", "uri"} {
			if v := node.Get(key); v.Type == gjson.String && v.Str != "" {
				return true
			}
		}
		return false
	}
	if node.IsArray() {
		found := false
		node.ForEach(func(_, item gjson.Result) bool {
			if interactionsContentHasSubstantivePayload(item) {
				found = true
				return false
			}
			return true
		})
		return found
	}
	return false
}

func interactionsStepHasSubstantivePayload(step gjson.Result) bool {
	if !step.Exists() || !step.IsObject() {
		return false
	}
	if step.Get("type").String() == "function_call" {
		return len(step.Get("name").String()) > 0
	}
	if interactionsContentHasSubstantivePayload(step.Get("content")) ||
		interactionsContentHasSubstantivePayload(step.Get("summary")) {
		return true
	}
	if text := step.Get("text"); text.Type == gjson.String && len(text.String()) > 0 {
		return true
	}
	return false
}

// IsInteractionsTokenEvent reports whether a Google Interactions streaming chunk carries
// substantive output token content (such as text, thought summaries, function call starts,
// or function argument deltas). It filters out lifecycle metadata events and thought signatures.
func IsInteractionsTokenEvent(payload []byte) bool {
	data := jsonPayload(payload)
	if len(data) == 0 {
		return false
	}

	root := gjson.ParseBytes(data)
	if !root.IsObject() {
		return false
	}

	if root.Get("error").Type != gjson.Null || root.Get("interaction.error").Type != gjson.Null {
		return false
	}

	eventType := root.Get("event_type").String()
	if eventType == "" {
		eventType = root.Get("type").String()
	}
	switch eventType {
	case "done", "interaction.created", "interaction.status_update":
		return false
	case "step.delta":
		delta := root.Get("delta")
		if !delta.Exists() || !delta.IsObject() {
			return false
		}
		switch delta.Get("type").String() {
		case "text", "thought_summary", "thought", "raw_thought":
			return delta.Get("content.text").Str != "" || delta.Get("text").Str != ""
		case "arguments_delta":
			return delta.Get("arguments").Str != ""
		case "thought_signature":
			return false
		default:
			return interactionsContentHasSubstantivePayload(delta) ||
				interactionsContentHasSubstantivePayload(delta.Get("content"))
		}
	case "step.start", "step.stop":
		return interactionsStepHasSubstantivePayload(root.Get("step"))
	case "interaction.completed", "finish":
		for _, step := range root.Get("interaction.steps").Array() {
			if interactionsStepHasSubstantivePayload(step) {
				return true
			}
		}
	}
	return false
}

// ObserveInteractionsTokenEvent inspects a Google Interactions streaming chunk and records TTFT
// if the frame represents the first meaningful token event. It records first-packet arrival time
// as fallback and returns immediately once effective token TTFT is set.
func ObserveInteractionsTokenEvent(reporter *UsageReporter, payload []byte) {
	if reporter == nil || len(payload) == 0 || reporter.IsTTFTSet() {
		return
	}
	reporter.ObserveTokenEvent(IsInteractionsTokenEvent(payload))
}
