package live

import (
	"encoding/json"
	"unicode/utf8"
)

// Both transcript triggers and delegation can supply questions. Validate the
// shape before acquiring the project lease. The provider evaluates the input.
func validDecisionQuestions(raw json.RawMessage) bool {
	var questions []json.RawMessage
	if json.Unmarshal(raw, &questions) != nil || len(questions) < 1 || len(questions) > 64 {
		return false
	}
	for _, item := range questions {
		q := liveFields(item, "type", "name", "instructions", "choices", "levels")
		if !validDecisionInput(q["instructions"]) || q["name"] != nil && !jsonStringValue(q["name"]) {
			return false
		}
		switch liveString(q["type"]) {
		case "predicate":
			if q["choices"] != nil || q["levels"] != nil {
				return false
			}
		case "choice":
			if q["levels"] != nil || !validDecisionOptions(q["choices"], "value", 255) {
				return false
			}
		case "score":
			if q["choices"] != nil || !validDecisionOptions(q["levels"], "label", 10) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// Values passed here are tokens already decoded by liveFields.
func jsonStringValue(raw json.RawMessage) bool { return len(raw) > 0 && raw[0] == '"' }

func validDecisionOptions(raw json.RawMessage, key string, max int) bool {
	var options []json.RawMessage
	if json.Unmarshal(raw, &options) != nil || len(options) < 2 || len(options) > max {
		return false
	}
	for _, option := range options {
		fields := liveFields(option, key, "description")
		if desc := fields["description"]; desc != nil && !jsonStringValue(desc) {
			return false
		}
		v := fields[key]
		if !jsonStringValue(v) && (key != "value" || string(v) != "false" && string(v) != "true") {
			return false
		}
	}
	return true
}

func validDecisionInput(raw json.RawMessage) bool {
	if jsonStringValue(raw) {
		return true
	}
	var content []json.RawMessage
	if json.Unmarshal(raw, &content) != nil || len(content) == 0 {
		return false
	}
	for _, part := range content {
		f := liveFields(part)
		switch liveString(f["type"]) {
		case "input_text":
			if !jsonStringValue(f["text"]) {
				return false
			}
		case "input_image":
			if liveString(f["image_url"]) == "" {
				return false
			}
		case "input_json":
			data := f["data"]
			if len(data) == 0 || data[0] != '{' && data[0] != '[' {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func validDecisionCommand(root map[string]json.RawMessage) bool {
	switch liveString(root["type"]) {
	case "decision.create":
		id := liveString(root["event_id"])
		return len(root) == 2 && id != "" && utf8.RuneCountInString(id) <= 256
	case "decision.item.create":
		return validDecisionItemKeys(root, "item") && liveFields(root["item"]) != nil
	case "decision.item.delete":
		return validDecisionItemKeys(root, "item_id") && liveString(root["item_id"]) != ""
	}
	return false
}

func validDecisionItemKeys(root map[string]json.RawMessage, key string) bool {
	if root[key] == nil {
		return false
	}
	id := root["event_id"]
	if id == nil {
		return len(root) == 2
	}
	return len(root) == 3 && (string(id) == "null" || jsonStringValue(id) && utf8.RuneCountInString(liveString(id)) <= 512)
}
