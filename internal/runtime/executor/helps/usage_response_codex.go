package helps

import (
	"bytes"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

// ObserveCodexResponse accepts a decoded SSE/WS event or a bare response
// ("json"). The caller may pass an already decoded event type. Only a
// confirmed transport disconnect uses a nil frame and "disconnected".
func (r *UsageReporter) ObserveCodexResponse(frame []byte, eventType string) {
	r.observeResponsesFrame(frame, eventType, false, false)
}

// ObserveResponsesTerminal reads status, incomplete reason and token counts
// together for an already classified Responses envelope.
func (r *UsageReporter) ObserveResponsesTerminal(frame []byte, eventType string) {
	r.observeResponsesFrame(frame, eventType, true, false)
}

// ObserveResponsesJSON reuses the envelope walk for tokens and work evidence.
func (r *UsageReporter) ObserveResponsesJSON(body []byte) {
	r.observeResponsesFrame(body, "json", true, false)
}

// ObserveResponsesEvent consumes a complete JSON event validated by
// ParseOpenAIStreamFrame before the next scanner iteration.
func (r *UsageReporter) ObserveResponsesEvent(event OpenAIStreamEvent, terminal *ResponsesTerminalTracker) {
	if event.Err != nil || len(event.Data) == 0 {
		return
	}
	r.observeResponsesFrame(event.Data, "", false, true)
	if terminal != nil {
		terminal.observeValidated(event.Data)
	}
}

func (r *UsageReporter) observeResponsesFrame(frame []byte, eventType string, tokens, validated bool) {
	if r == nil {
		return
	}
	if frame == nil && eventType == "disconnected" {
		r.mu.Lock()
		if !r.published && r.responseExecution.Status == usage.StatusUnset {
			r.responseExecution.Status = usage.StatusDisconnected
			r.observeDeadlineIdentity(&codexUsageFrame{}, &r.responseExecution)
		}
		r.mu.Unlock()
		return
	}

	// Keep ordinary deltas on the original metadata-only path, even when
	// the executor has not decoded the event type yet.
	if codexUsageDelta(frame, eventType) {
		if util.JSONMayContainAnyField(frame, "model", "modelVersion", "service_tier") {
			r.ObserveResponseMetadata(frame)
		}
		return
	}

	var fields codexUsageFrame
	evidence := fields.read(bytes.TrimSpace(frame), eventType)
	detail := fields.detail(frame)
	metadata := detail.ResponseModel != "" || detail.ResponseServiceTier != ""
	hasUsage := tokens && len(fields.usage) > 0
	if (!metadata && !hasUsage && !fields.hasIdentity() && evidence == (usage.ExecutionInfo{})) || (!validated && !gjson.ValidBytes(frame)) {
		return
	}
	if hasUsage {
		node := gjson.Parse(unsafe.String(unsafe.SliceData(fields.usage), len(fields.usage)))
		if hasOpenAIStyleUsageTokenFields(node) {
			counts := parseOpenAIStyleUsageNode(node)
			preserveResponseMetadata(&counts, detail)
			detail = counts
			metadata = true
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.published {
		return
	}
	dst := &r.responseExecution
	if fields.item && (dst.Status != usage.StatusUnset || !r.acceptDeadlineItem(&fields, &evidence)) {
		return
	}
	r.observeDeadlineIdentity(&fields, &evidence)
	if metadata {
		r.observedDetail = mergeObservedUsageDetail(r.observedDetail, detail, reportsReasoningSeparately(r.provider))
		r.observed = true
	}
	// A replay cannot turn a terminal error into success, or replace a named
	// response's final evidence. Still honor a subsequent explicit failure.
	switch dst.Status {
	case usage.StatusFailed, usage.StatusCancelled, usage.StatusDisconnected:
		return
	case usage.StatusCompleted, usage.StatusIncomplete:
		if (r.link != nil || r.httpIdentity.hasID()) &&
			(evidence.Status == usage.StatusUnset || evidence.Status == usage.StatusCompleted || evidence.Status == dst.Status) {
			return
		}
	}
	if p := persistentEffort(evidence.ResponseEffort.String(), r.provider == "codex"); p != usage.PersistentUnset {
		r.responseProtocol = p
	} else if evidence.ResponseEffort != usage.EffortUnset && r.responseProtocol != usage.PersistentResponses {
		r.responseProtocol = usage.PersistentUnset
	}
	if fields.public {
		r.responseProtocol = usage.PersistentResponses
	}
	if evidence.ResponseEffort != usage.EffortUnset {
		dst.ResponseEffort = evidence.ResponseEffort
	}
	dst.ResponsePersistent = dst.ResponsePersistent || evidence.ResponsePersistent
	if evidence.DeadlineReason != usage.DeadlineUnset {
		dst.DeadlineReason, dst.DeadlineAt = evidence.DeadlineReason, evidence.DeadlineAt
	}
	if evidence.Status != usage.StatusUnset {
		dst.Status = evidence.Status
		r.steered = fields.steered
		if evidence.Status != usage.StatusIncomplete {
			dst.IncompleteReason = usage.IncompleteUnset
		}
	}
	if evidence.IncompleteReason != usage.IncompleteUnset {
		dst.IncompleteReason = evidence.IncompleteReason
	}
}

func codexUsageDelta(frame []byte, eventType string) bool {
	if eventType != "" {
		return strings.HasSuffix(eventType, ".delta")
	}
	rest, ok := bytes.CutPrefix(frame, []byte(`{"type":`))
	if !ok {
		return false
	}
	rest, ok = bytes.CutPrefix(rest[skipCodexJSONSpace(rest, 0):], []byte(`"response.`))
	if !ok {
		return false
	}
	kind, _, found := bytes.Cut(rest[:min(len(rest), 64)], []byte{'"'})
	return found && bytes.HasSuffix(kind, []byte(".delta"))
}

// A normal Codex response carries both fields directly. Keep their raw
// slices while visiting the envelope so a late field does not require a
// second search through output. Delegate alias precedence to responseMetadata.
type codexUsageFrame struct {
	checkFailure                               bool
	model, tier, reasoning, status, incomplete []byte
	output                                     usage.ExecutionInfo
	aliases, public, steered                   bool
	envelope, item, ambiguous                  bool
	allowMirroredParent, parentNested          bool
	id, eventID, parent, usage                 []byte
	sequence                                   uint64
}

func (m *codexUsageFrame) hasIdentity() bool {
	return m.envelope && (m.id != nil || m.eventID != nil || m.parent != nil || m.ambiguous)
}

// A gateway may mirror the parent's ID in both the event and its response.
// Only pending metadata allows one matching pair. Deadline ownership still
// requires a single reference. Duplicate keys at one level remain ambiguous.
func (m *codexUsageFrame) readParent(raw []byte, nested bool) {
	if m.parent != nil {
		if !m.allowMirroredParent || m.parentNested == nested {
			m.ambiguous = true
		} else if !bytes.Equal(m.parent, []byte("null")) && !bytes.Equal(raw, []byte("null")) {
			previous := deadlineString(m.parent)
			m.ambiguous = m.ambiguous || previous == "" || previous != deadlineString(raw)
		}
		m.allowMirroredParent = false
	}
	m.parent, m.parentNested = raw, nested
}

func (m *codexUsageFrame) responseID() (string, deadlineHash) {
	raw := m.id
	if raw == nil {
		raw = m.eventID
	}
	value := deadlineString(raw)
	id := deadlineID(value)
	if id == (deadlineHash{}) || m.eventID != nil && m.id != nil && deadlineString(m.eventID) != value {
		m.ambiguous = true
	}
	return value, id
}

func (m *codexUsageFrame) detail(frame []byte) usage.Detail {
	if m.aliases {
		return responseMetadata(frame, usage.Detail{})
	}
	return usage.Detail{
		ResponseModel:       cleanUsageString(codexUsageString(m.model), responseModelLimit),
		ResponseServiceTier: cleanUsageString(codexUsageString(m.tier), responseTierLimit),
	}
}

// Descend into response and output before skipping unrelated values. In
// particular, escaped function arguments are skipped once, not once per
// envelope level. The only validating pass is gjson.ValidBytes before merge.
func (m *codexUsageFrame) read(frame []byte, eventType string) (out usage.ExecutionInfo) {
	if len(frame) == 0 || frame[0] != '{' {
		return out
	}
	c := codexUsageCursor(frame)
	if eventType == "json" {
		m.response(&c)
	} else {
		var item usage.ExecutionInfo
		var sequence []byte
		var seenResponse, seenItem bool
		c.object(func(key string) {
			if key == "response" && !seenResponse {
				seenResponse = true
				m.response(&c)
				return
			}
			if key == "item" && !seenItem {
				seenItem = true
				c.deadline(&item)
				return
			}
			raw := c.value()
			switch key {
			case "type":
				if eventType == "" {
					eventType = codexUsageLabel(raw)
				}
			case "sequence_number":
				sequence = bytes.TrimSpace(raw)
			case "response_id":
				m.ambiguous = m.ambiguous || m.eventID != nil
				m.eventID = raw
			case "previous_response_id":
				m.readParent(raw, false)
			case "error", "body", "status", "status_code", "code":
				m.signalFailure(key, raw)
			case "response":
				m.ambiguous, m.aliases = true, true
			case "model", "modelVersion", "service_tier", "message", "interaction", "usage":
				m.aliases = true
			}
		})
		switch eventType {
		case "response.output_item.added", "response.output_item.done":
			m.item = true
			if item.DeadlineAt != 0 && len(sequence) > 0 && len(sequence) <= 19 {
				if n, err := strconv.ParseUint(string(sequence), 10, 63); err == nil {
					m.sequence = n + 1 // Zero denotes an unsequenced item.
				}
			}
			return item
		case "response.completed", "response.done":
			out.Status = usage.StatusCompleted
		case "response.incomplete":
			out.Status = usage.StatusIncomplete
		case "response.failed", "response.error", "error":
			out.Status = usage.StatusFailed
		case "response.cancelled", "response.canceled":
			out.Status = usage.StatusCancelled
		case "response.disconnected":
			out.Status = usage.StatusDisconnected
		case "", "response.created", "response.queued", "response.in_progress":
		default:
			return out
		}
	}
	m.envelope = true
	out.ResponseEffort = usage.ParseEffort(codexUsagePath(m.reasoning, "effort"))
	m.public = codexUsagePath(m.reasoning, "experimental", "persistent", "deadline") == "24h"
	out.ResponsePersistent = m.public
	status := codexUsageLabel(m.status)
	// Explicit errors take precedence over completion and over a nominally
	// steered interruption. Neither can reopen a failed response.
	parsed := usage.ParseResponseStatus(status)
	if strings.EqualFold(strings.TrimSpace(status), "canceled") {
		parsed = usage.StatusCancelled
	}
	if raw := bytes.TrimSpace(m.status); len(raw) == 3 {
		if code, _ := strconv.Atoi(string(raw)); code >= 400 && code <= 599 {
			parsed = usage.StatusFailed
		}
	}
	if parsed != usage.StatusUnset && (out.Status == usage.StatusUnset || out.Status == usage.StatusCompleted ||
		out.Status == usage.StatusIncomplete && parsed != usage.StatusCompleted) {
		out.Status = parsed
	}
	if m.checkFailure && (CodexTerminalErrorNode(frame).Exists() || CodexTerminalHTTPStatus(frame) != 0) {
		out.Status = usage.StatusFailed
	}
	if out.Status == usage.StatusIncomplete {
		reason := codexUsagePath(m.incomplete, "reason")
		m.steered = reason == "steered"
		if strings.EqualFold(strings.TrimSpace(reason), "max_tokens") {
			out.IncompleteReason = usage.IncompleteTokens
		} else {
			out.IncompleteReason = usage.ParseIncompleteReason(reason)
		}
		out.ResponsePersistent = out.ResponsePersistent || out.IncompleteReason == usage.IncompleteDeadline
	}
	if m.output.ResponsePersistent && (out.Status != usage.StatusUnset || eventType == "json" && status == "") {
		out.ResponsePersistent = true
		out.DeadlineAt, out.DeadlineReason = m.output.DeadlineAt, m.output.DeadlineReason
	}
	return out
}

// Avoid a full error lookup for normal status names, nulls and 2xx codes.
func (m *codexUsageFrame) signalFailure(key string, raw []byte) {
	if m.checkFailure || len(raw) == 0 {
		return
	}
	switch key {
	case "error":
		m.checkFailure = !bytes.Equal(raw, []byte("null"))
	case "body":
		m.checkFailure = raw[0] == '{'
	default:
		m.checkFailure = raw[0] >= '0' && raw[0] <= '9' && !bytes.Equal(raw, []byte("200"))
	}
}

func (m *codexUsageFrame) response(c *codexUsageCursor) {
	c.object(func(key string) {
		if key == "output" && c.consume('[') {
			for !c.consume(']') {
				c.deadline(&m.output)
				if !c.consume(',') {
					c.consume(']')
					break
				}
			}
			return
		}
		raw := c.value()
		switch key {
		case "id":
			m.ambiguous = m.ambiguous || m.id != nil
			m.id = raw
		case "previous_response_id":
			m.readParent(raw, true)
		case "model":
			if m.model == nil {
				m.model = raw
			}
		case "service_tier":
			if m.tier == nil {
				m.tier = raw
			}
		case "modelVersion", "message", "interaction", "response":
			m.aliases = true
		case "usage":
			m.usage = raw
			m.aliases = m.aliases || (len(raw) > 0 && raw[0] == '{' && util.JSONMayContainAnyField(raw, "service_tier"))
		case "reasoning":
			m.reasoning = raw
		case "status":
			m.status = raw
			m.signalFailure(key, raw)
		case "error", "status_code", "code", "body":
			m.signalFailure(key, raw)
		case "incomplete_details":
			m.incomplete = raw
		}
	})
}

// A forward-only view of the current frame. Each visitor consumes its value
// or descends into the next known object. Never retain the view on a reporter.
type codexUsageCursor []byte

func (c *codexUsageCursor) consume(ch byte) bool {
	b := *c
	i := skipCodexJSONSpace(b, 0)
	if i == len(b) || b[i] != ch {
		return false
	}
	*c = b[skipCodexJSONSpace(b, i+1):]
	return true
}

func (c *codexUsageCursor) value() []byte {
	b := *c
	if len(b) == 0 {
		return nil
	}
	var end int
	switch b[0] {
	case '"', '[', '{':
		end, _ = scanCodexJSONValue(b, 0)
	default:
		// An unexpected scalar in output can also end at the array bracket.
		end = bytes.IndexAny(b, ",]}")
		if end < 0 {
			end = len(b)
		}
	}
	*c = b[end:]
	return b[:end]
}

func (c *codexUsageCursor) object(field func(string)) {
	if !c.consume('{') {
		c.value()
		return
	}
	for len(*c) > 0 && (*c)[0] == '"' {
		name := codexUsageLabel(c.value())
		if !c.consume(':') {
			return
		}
		field(name)
		if !c.consume(',') {
			break
		}
	}
	c.consume('}')
}

func codexUsagePath(raw []byte, path ...string) string {
	for _, name := range path {
		if len(raw) == 0 || raw[0] != '{' {
			return ""
		}
		var value []byte
		_ = visitCodexTopLevelFieldsUntil(raw, func(key, v []byte) bool {
			if codexUsageLabel(key) != name {
				return true
			}
			value = v
			return false
		})
		raw = value
	}
	return codexUsageLabel(raw)
}

// Bound escaped enum labels and timestamps before unquoting them.
func codexUsageLabel(raw []byte) string {
	if len(raw) > 6*64+2 && raw[0] == '"' {
		return "unknown"
	}
	return codexUsageString(raw)
}

func codexUsageString(raw []byte) string {
	if len(raw) < 2 || raw[0] != '"' {
		return ""
	}
	return gjson.Parse(unsafe.String(unsafe.SliceData(raw), len(raw))).Str
}

func (c *codexUsageCursor) deadline(out *usage.ExecutionInfo) {
	var kind, reason, deadline string
	c.object(func(key string) {
		raw := c.value()
		switch key {
		case "type":
			kind = codexUsageLabel(raw)
		case "reason":
			reason = codexUsageLabel(raw)
		case "deadline":
			deadline = codexUsageLabel(raw)
		}
	})
	if kind != "reasoning_deadline" {
		return
	}
	parsed := usage.ParseDeadlineReason(reason)
	switch parsed {
	case usage.DeadlineActivated, usage.DeadlineTurnStart, usage.DeadlineUpdated:
		if at, err := time.Parse(time.RFC3339, deadline); err == nil && at.Unix() > 0 {
			out.ResponsePersistent = true
			out.DeadlineAt, out.DeadlineReason = at.Unix(), parsed
		}
	}
}
