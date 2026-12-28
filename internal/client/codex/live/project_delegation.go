package live

import (
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Reattachment, fork authorization and accounting share the last confirmed
// delegation model. A stored reference must not keep the active meter, the
// access credential or the original request alive.
type delegationModel struct {
	name atomic.Pointer[string]
}

func newDelegationModel(name string) *delegationModel {
	if name == "" {
		return nil
	}
	m := new(delegationModel)
	m.confirm(name)
	return m
}

func (m *delegationModel) confirm(name string) {
	if m != nil && name != "" && name != m.current() {
		m.name.Store(&name)
	}
}

func (m *delegationModel) current() string {
	if m != nil {
		if value := m.name.Load(); value != nil {
			return *value
		}
	}
	return ""
}

// The session remembers capabilities and model identities only. No tool
// configuration, prompts, credentials or message history survive startup.
type livePolicy struct {
	kind          string
	tools, stored bool
}

type projectSource struct {
	id  string
	ref *projectReference
}

func (s projectSource) request(model, delegation string, body []byte) auth.ProjectMediaRequest {
	r := auth.ProjectMediaRequest{Model: model, Delegation: delegation, Body: body}
	if s.ref != nil {
		r.AuthID, r.Instance = s.ref.authID, s.ref.instance
	}
	return r
}

func (s projectSource) path() string {
	if s.ref != nil {
		return "/live/sessions/" + s.id + "/fork"
	}
	return "/live/sessions"
}

func (s projectSource) settings(session map[string]json.RawMessage, f config.MultimediaConfig) (policy livePolicy, model, delegation string, err error) {
	policy = livePolicy{kind: "client", tools: f.LiveTools}
	model = liveString(session["model"])
	if s.ref != nil {
		source := s.ref.project
		if !f.LiveStorage || !source.policy.stored || source.policy.tools && !f.LiveTools {
			err = errors.New("Source session permissions are unavailable")
			return
		}
		policy = source.policy
		policy.tools = f.LiveTools
		model, delegation = source.model, source.delegation.current()
	}
	if !auth.IsProjectLiveModel(model) {
		err = errors.New("Expected session.model gpt-live-1.1 or gpt-live-1.2")
		return
	}
	if raw := session["store"]; raw != nil {
		policy.stored = string(raw) == "true"
	}
	if policy.stored && !f.LiveStorage {
		err = errors.New("Session storage requires multimedia.live-storage")
		return
	}
	if raw := session["delegation"]; raw != nil && string(raw) != "null" {
		kind := liveString(liveFields(raw)["type"])
		if s.ref != nil {
			if kind == "" {
				kind = "responses"
			}
			if kind != "responses" || policy.kind != kind {
				err = errors.New("A fork may only update an inherited Responses backend")
				return
			}
		}
		policy.kind = kind
		var ok bool
		delegation, ok = policy.backend(raw, delegation, s.ref != nil)
		if !ok {
			err = errors.New("Invalid Live delegation. Advanced tools and Decisions require multimedia.live-tools")
			return
		}
	} else if s.ref != nil && session["delegation"] != nil {
		err = errors.New("A fork inherits its delegation type")
		return
	}
	if !policy.validTriggers(session["triggers"]) {
		err = errors.New("Invalid or disabled Decisions triggers")
	}
	return
}

func (p livePolicy) backend(raw json.RawMessage, bound string, update bool) (string, bool) {
	d := liveFields(raw, "type", "responses", "decisions", "acknowledgement_delay_ms")
	if d == nil || d["type"] != nil && liveString(d["type"]) != p.kind {
		return "", false
	}
	if v := d["acknowledgement_delay_ms"]; v != nil {
		var delay *int
		if json.Unmarshal(v, &delay) != nil || delay == nil || *delay < 0 || *delay > 800 {
			return "", false
		}
	}
	var settings map[string]json.RawMessage
	switch p.kind {
	case "client":
		return "", d["responses"] == nil && d["decisions"] == nil
	case "decisions":
		if !p.tools || d["responses"] != nil {
			return "", false
		}
		if update && d["decisions"] == nil {
			return bound, true
		}
		settings = liveFields(d["decisions"], "model", "questions")
		if !update || settings["questions"] != nil {
			if !validDecisionQuestions(settings["questions"]) {
				return "", false
			}
		}
	case "responses":
		if d["decisions"] != nil {
			return "", false
		}
		if update && d["responses"] == nil {
			return bound, true
		}
		settings = liveFields(d["responses"], "model", "instructions", "tools", "tool_choice", "max_output_tokens", "parallel_tool_calls", "include_input_audio", "reasoning", "service_tier", "text")
		if update && settings["include_input_audio"] != nil || !validBackendTools(settings, p.tools) {
			return "", false
		}
	default:
		return "", false
	}
	if settings == nil {
		return "", false
	}
	if update && settings["model"] == nil {
		return bound, bound != ""
	}
	m := liveString(settings["model"])
	return m, m != "" && len(m) <= 256 && strings.TrimSpace(m) == m && !registry.IsNativeAudioModel(m) && (!update || p.tools || m == bound)
}

func (p livePolicy) validTriggers(raw json.RawMessage) bool {
	if raw == nil {
		return true
	}
	var list []json.RawMessage
	if json.Unmarshal(raw, &list) != nil || list == nil || len(list) > 2 {
		return false
	}
	var prev string
	for _, item := range list {
		t := liveFields(item, "type", "event_type", "decisions")
		event := liveString(t["event_type"])
		if !p.tools || event == prev || event != "session.input_transcript.delta" && event != "session.output_transcript.delta" ||
			t["type"] != nil && liveString(t["type"]) != "decisions" || !validDecisionQuestions(liveFields(t["decisions"], "questions")["questions"]) {
			return false
		}
		prev = event
	}
	return true
}

func validBackendTools(settings map[string]json.RawMessage, extended bool) bool {
	if raw := settings["tools"]; raw != nil {
		var tools []json.RawMessage
		if json.Unmarshal(raw, &tools) != nil || tools == nil || len(tools) > 128 {
			return false
		}
		for _, item := range tools {
			if !allowedLiveTool(item, extended, false) {
				return false
			}
		}
	}
	if choice := settings["tool_choice"]; choice != nil {
		switch liveString(choice) {
		case "auto", "none", "required":
			return true
		}
		return extended && allowedLiveTool(choice, true, true)
	}
	return true
}

// Hosted tools run at the upstream provider. Do not accept inline MCP
// credentials or arbitrary headers. A tool declaration is never executed by CPA.
func allowedLiveTool(raw json.RawMessage, extended, choice bool) bool {
	entry := liveFields(raw)
	kind := liveString(entry["type"])
	if !extended {
		return kind == "web_search" && len(entry) == 1
	}
	switch kind {
	case "function":
		return liveString(entry["name"]) != ""
	case "file_search", "code_interpreter", "web_search", "tool_search", "image_generation":
		return true
	case "mcp":
		if liveString(entry["server_label"]) == "" || entry["authorization"] != nil || entry["headers"] != nil {
			return false
		}
		if choice {
			return true
		}
		name := liveString(entry["server_url"])
		if name == "" {
			return liveString(entry["connector_id"]) != ""
		}
		target, err := url.Parse(name)
		return err == nil && target.Scheme == "https" && target.Hostname() != "" && target.User == nil && target.RawQuery == "" && target.Fragment == ""
	}
	return false
}

// The direct data channel never traverses CPA. Delegate only the safe subset
// of client events to it. Changes of backend always use an authenticated
// control connection where the selected project can be checked again.
func (p livePolicy) permissions(session map[string]json.RawMessage) error {
	allowed := []string{"session.close", "session.input_audio.mute", "session.input_audio.unmute", "session.output_audio.fixture.play", "session.instructions.append", "session.thinking.append", "session.commentary.append"}
	if p.kind == "responses" {
		allowed = append(allowed, "response.item.create", "response.create")
	}
	if p.kind == "decisions" {
		allowed = append(allowed, "decision.create", "decision.item.create", "decision.item.delete")
	}
	client := liveFields(session["client"])
	channel := liveFields(client["data_channel"])
	if channel == nil {
		channel = make(map[string]json.RawMessage)
	}
	raw := channel["allowed_client_events"]
	if raw != nil && liveString(raw) != "all" {
		var events []string
		if json.Unmarshal(raw, &events) != nil {
			return errLiveOptions
		}
		for _, e := range events {
			if !slices.Contains(allowed, e) {
				return errors.New("Use a project sideband for restricted Live events and session.update")
			}
		}
		return nil
	}
	channel["allowed_client_events"], _ = json.Marshal(allowed)
	session["client"], _ = json.Marshal(map[string]any{"data_channel": channel})
	return nil
}
