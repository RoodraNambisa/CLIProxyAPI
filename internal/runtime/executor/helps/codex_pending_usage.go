package helps

import (
	"bytes"
	"strconv"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps/codexterminal"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

// CodexPendingUsage belongs to the stream reader. Metadata cannot choose a
// successor. Keep two recent IDs separate so a stray event cannot mix fields
// or displace the only observation for the child being confirmed.
type CodexPendingUsage struct {
	window *pendingUsageWindow
}

type pendingUsageWindow struct {
	confirmed  deadlineHash
	candidates [2]pendingResponseMetadata
}

type pendingResponseMetadata struct {
	id          deadlineHash
	model, tier string
	effort      usage.Effort
}

// Use the regular envelope reader for field ownership, aliases and errors.
// The raw fields never escape the current frame.
func pendingUsageFields(kind string, frame []byte) (codexUsageFrame, deadlineHash, usage.ExecutionInfo) {
	fields := codexUsageFrame{allowMirroredParent: true}
	evidence := fields.read(bytes.TrimSpace(frame), kind)
	// The event may name the child while response.id is still a placeholder.
	// This is candidate evidence only, never sufficient for Confirm.
	if bytes.Equal(fields.id, []byte("null")) || bytes.Equal(fields.id, []byte(`""`)) {
		fields.id = nil
	}
	var id deadlineHash
	if fields.id != nil || fields.eventID != nil {
		_, id = fields.responseID()
		if fields.ambiguous {
			id = deadlineHash{}
		}
	}
	return fields, id, evidence
}

func pendingMetadataHint(frame []byte) bool {
	return util.JSONMayContainAnyField(frame, "model", "modelVersion", "service_tier")
}

// Observe can stage a provisional creation named by response_id. Deltas and
// output events supply metadata, never effort, usage counts or output content.
func (p *CodexPendingUsage) Observe(kind string, frame []byte) {
	if kind == "response.created" {
		// A new provisional window supersedes the previous confirmed child.
		if p.window == nil || p.window.confirmed != (deadlineHash{}) {
			p.window = new(pendingUsageWindow)
		}
	}
	if p.window == nil || p.window.confirmed != (deadlineHash{}) {
		return
	}
	switch kind {
	case "response.created", "response.in_progress", "response.queued", "response.metadata":
	default:
		if !pendingMetadataHint(frame) {
			return
		}
	}
	// Validate before extracting strings. The ordinary delta observer skips
	// error inspection, but a failed event cannot supply pending evidence.
	if !codexterminal.Inspect(frame).OK() {
		return
	}
	f, id, evidence := pendingUsageFields(kind, frame)
	if id == (deadlineHash{}) || evidence.Status != usage.StatusUnset {
		return
	}
	switch codexUsageLabel(f.status) {
	case "":
		// Non-envelope events skip the regular reader's numeric status check.
		if len(f.status) == 3 {
			if code, _ := strconv.Atoi(string(f.status)); code >= 400 && code <= 599 {
				return
			}
		}
	case "in_progress", "queued":
	default:
		return
	}
	// Bound escaped direct values before decoding. The regular metadata
	// reader applies the decoded limits and handles alias precedence.
	if len(f.model) > 6*responseModelLimit+2 {
		f.model = nil
	}
	if len(f.tier) > 6*responseTierLimit+2 {
		f.tier = nil
	}
	detail := f.detail(frame)
	model, tier, effort := detail.ResponseModel, detail.ResponseServiceTier, evidence.ResponseEffort
	if model == "" && tier == "" && effort == usage.EffortUnset {
		return
	}
	latest, previous := &p.window.candidates[0], &p.window.candidates[1]
	if latest.id != id {
		*latest, *previous = *previous, *latest
		if latest.id != id {
			*latest = pendingResponseMetadata{id: id}
		}
	}
	if model != "" {
		latest.model = model
	}
	if tier != "" {
		latest.tier = tier
	}
	if effort != usage.EffortUnset {
		latest.effort = effort
	}
}

// Confirm consumes the candidates once, after the normal observer has
// processed the new child. Fill only missing fields, never deadlines or counts.
func (p *CodexPendingUsage) Confirm(r *UsageReporter, frame []byte) {
	w := p.window
	if w == nil || w.confirmed != (deadlineHash{}) || r == nil {
		p.window = nil
		return
	}
	f, id, formal := pendingUsageFields("", frame)
	if f.id == nil || id == (deadlineHash{}) {
		p.window = nil
		return
	}
	candidates := w.candidates
	*w = pendingUsageWindow{confirmed: id}
	for _, candidate := range candidates {
		if candidate.id != id {
			continue
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.published {
			return
		}
		if candidate.model != "" || candidate.tier != "" {
			preserveResponseMetadata(&r.observedDetail, usage.Detail{
				ResponseModel: candidate.model, ResponseServiceTier: candidate.tier,
			})
			r.observed = true
		}
		// The deadline reader deliberately clears evidence on repeated parent
		// fields. Never let an earlier hint override an explicit final effort
		// when both references point to the same parent.
		effort := formal.ResponseEffort
		if effort == usage.EffortUnset {
			effort = candidate.effort
		}
		if effort != usage.EffortUnset && r.responseExecution.ResponseEffort == usage.EffortUnset {
			r.responseExecution.ResponseEffort = effort
			if r.responseProtocol == usage.PersistentUnset {
				r.responseProtocol = persistentEffort(effort.String(), r.provider == "codex")
			}
		}
		return
	}
}

// ShouldObserve guards metadata after a delayed confirmation. Ordinary
// deltas take the same single field hint as ObserveCodexResponse.
func (p *CodexPendingUsage) ShouldObserve(kind string, frame []byte) bool {
	if p.window == nil || p.window.confirmed == (deadlineHash{}) {
		return true
	}
	switch kind {
	case "response.created", "response.in_progress", "response.queued", "response.metadata":
	case "response.completed", "response.done", "response.incomplete", "response.failed", "response.error",
		"error", "response.cancelled", "response.canceled", "response.disconnected":
		return true // Terminal handling belongs to the turn and the normal observer.
	default:
		if !pendingMetadataHint(frame) {
			return !codexUsageDelta(frame, kind)
		}
	}
	f, id, _ := pendingUsageFields(kind, frame)
	return !f.ambiguous && (f.id == nil && f.eventID == nil || id == p.window.confirmed)
}
