package live

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

var errLiveOptions = errors.New("Invalid Live session options, audio gain, wake policy or data channel permissions")

func validLiveNumber(raw json.RawMessage, low, high float64) bool {
	if raw == nil {
		return true
	}
	var value *float64
	return json.Unmarshal(raw, &value) == nil && value != nil && *value >= low && *value <= high
}

func validLiveOptions(fields map[string]json.RawMessage) bool {
	if fields == nil {
		return false
	}
	if raw := fields["store"]; raw != nil && string(raw) != "true" && string(raw) != "false" {
		return false
	}
	if raw := fields["speech_eagerness"]; raw != nil {
		switch liveString(raw) {
		case "low", "medium", "high":
		default:
			return false
		}
	}
	if raw := fields["wake_policy"]; raw != nil {
		policy := liveFields(raw, "type", "vad_threshold")
		if policy == nil || policy["type"] != nil && liveString(policy["type"]) != "speech" || !validLiveNumber(policy["vad_threshold"], 0, 1) {
			return false
		}
	}
	if raw := fields["input"]; raw != nil && !bytes.HasPrefix(raw, []byte("[")) {
		return false
	}
	if raw := fields["safety_identifier"]; raw != nil && !bytes.Equal(raw, []byte("null")) && (len(raw) == 0 || raw[0] != '"' || utf8.RuneCountInString(liveString(raw)) > 128) {
		return false
	}
	if raw := fields["audio"]; raw != nil {
		fields := liveFields(raw)
		if fields == nil {
			return false
		}
		if output := fields["output"]; output != nil {
			speaker := liveFields(output)
			if speaker == nil || !validLiveNumber(speaker["gain_db"], -12, 12) {
				return false
			}
		}
	}
	if raw := fields["client"]; raw != nil {
		client := liveFields(raw, "data_channel")
		dc := liveFields(client["data_channel"], "allowed_client_events", "allowed_server_events")
		if dc == nil || !validLiveSelectors(dc["allowed_client_events"], true) || !validLiveSelectors(dc["allowed_server_events"], false) {
			return false
		}
	}
	return true
}

func validLiveSelectors(raw json.RawMessage, fromClient bool) bool {
	if raw == nil || liveString(raw) == "all" {
		return true
	}
	var values []json.RawMessage
	if json.Unmarshal(raw, &values) != nil || values == nil || len(values) > 256 {
		return false
	}
	valid := func(v string) bool {
		return v != "" && len(v) <= 256 && strings.IndexFunc(v, func(c rune) bool { return c <= ' ' || c > 126 }) < 0
	}
	for _, v := range values {
		if fromClient {
			if !valid(liveString(v)) {
				return false
			}
			continue
		}
		pair := liveFields(v, "type", "response_event")
		name := liveString(pair["type"])
		if !valid(name) {
			return false
		}
		if name == "response.event" {
			if !valid(liveString(pair["response_event"])) {
				return false
			}
		} else if pair["response_event"] != nil {
			return false
		}
	}
	return true
}
