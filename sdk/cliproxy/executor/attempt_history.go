package executor

import (
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"time"
)

const (
	maxAttemptDetails    = 16
	maxAttemptEntryBytes = 768
)

// AttemptDetail describes one observed dispatch. A nil DurationMS means the
// end of the attempt was not observed. Zero is a measured sub-millisecond call.
type AttemptDetail struct {
	UpstreamTarget     string           `json:"upstream_target,omitempty"`
	UpstreamTransport  string           `json:"upstream_transport,omitempty"`
	WSTransfer         WSTransfer       `json:"ws_transfer,omitempty"`
	WSConnection       WSConnection     `json:"ws_connection,omitempty"`
	WSRecovery         WSRecovery       `json:"ws_recovery,omitempty"`
	WSRecoveryReason   WSRecoveryReason `json:"ws_recovery_reason,omitempty"`
	WSInterrupt        WSInterrupt      `json:"ws_interrupt,omitempty"`
	Number             uint16           `json:"number"`
	AuthIndex          string           `json:"auth_index,omitempty"`
	DurationMS         *int64           `json:"duration_ms,omitempty"`
	Outcome            string           `json:"outcome"`
	StatusCode         int              `json:"status_code,omitempty"`
	UpstreamStatusCode int              `json:"upstream_status_code,omitempty"`
	ErrorCode          string           `json:"error_code,omitempty"`
}

// AttemptHistory is a frozen, bounded view of a retried request. The original
// numbers identify the gap between the first and the most recent dispatches.
type AttemptHistory struct {
	entries []attemptResult
}

// Len returns zero for an absent history.
func (h *AttemptHistory) Len() int {
	if h == nil {
		return 0
	}
	return len(h.entries)
}

// At returns an independent value or the zero value for an invalid index.
func (h *AttemptHistory) At(i int) AttemptDetail {
	if i < 0 || i >= h.Len() {
		return AttemptDetail{}
	}
	return h.entries[i].detail()
}

// MatchesAuth checks already normalized credential indexes without expanding
// an attempt into a display record (which allocates duration and error fields).
// The caller supplies a lower-case search term and any matching catalog indexes.
func (h *AttemptHistory) MatchesAuth(term string, indexes map[string]struct{}) bool {
	if h == nil || term == "" {
		return false
	}
	for i := range h.entries {
		index := h.entries[i].index[:]
		if index[0] == 0 {
			continue
		}
		if _, ok := indexes[string(index)]; ok || bytes.Contains(index, []byte(term)) {
			return true
		}
	}
	return false
}

func (h AttemptHistory) MarshalJSON() ([]byte, error) {
	// All text is a validated index, safe ASCII target or fixed enum. Encode
	// directly to avoid allocating strings and duration pointers per entry.
	b := make([]byte, 0, 2+len(h.entries)*192)
	b = append(b, '[')
	for i, r := range h.entries {
		if i != 0 {
			b = append(b, ',')
		}
		b = append(b, `{"number":`...)
		b = strconv.AppendUint(b, uint64(r.number), 10)
		if r.index[0] != 0 {
			b = append(b, `,"auth_index":"`...)
			b = append(b, r.index[:]...)
			b = append(b, '"')
		}
		if r.target != "" {
			b = append(b, `,"upstream_target":"`...)
			b = append(b, r.target...)
			b = append(b, '"')
		}
		b = r.appendProtocol(b)
		if r.ms >= 0 {
			b = append(b, `,"duration_ms":`...)
			b = strconv.AppendInt(b, r.ms, 10)
		}
		b = append(b, `,"outcome":"`...)
		b = append(b, attemptOutcomes[r.outcome]...)
		b = append(b, '"')
		if r.status != 0 {
			b = append(b, `,"status_code":`...)
			b = strconv.AppendUint(b, uint64(r.status), 10)
		}
		if r.upstream != 0 {
			b = append(b, `,"upstream_status_code":`...)
			b = strconv.AppendUint(b, uint64(r.upstream), 10)
		}
		if r.outcome == attemptFailed {
			b = append(b, `,"error_code":"`...)
			b = r.appendErrorCode(b)
			b = append(b, '"')
		}
		b = append(b, '}')
	}
	return append(b, ']'), nil
}

// UnmarshalJSON only initializes a fresh history. Invalid optional history
// must not prevent importing the enclosing usage record. Bound both input
// bytes and item count before allocating the shared snapshot.
func (h *AttemptHistory) UnmarshalJSON(data []byte) error {
	if h == nil || len(h.entries) != 0 || len(data) > maxAttemptDetails*maxAttemptEntryBytes {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	if token, err := decoder.Token(); err != nil || token != json.Delim('[') {
		return nil
	}
	var entries [maxAttemptDetails]attemptResult
	n := 0
	for decoder.More() {
		var v AttemptDetail
		start := decoder.InputOffset()
		if n == len(entries) || decoder.Decode(&v) != nil || decoder.InputOffset()-start > maxAttemptEntryBytes {
			return nil
		}
		if (n == 0 && v.Number != 1) || (n > 0 && v.Number <= entries[n-1].number) {
			return nil
		}
		entries[n] = newAttemptResult(v)
		entries[n].target = UpstreamTarget(v.UpstreamTarget)
		n++
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim(']') || n < 2 {
		return nil
	}
	if len(bytes.TrimSpace(data[decoder.InputOffset():])) > 0 {
		return nil
	}
	h.entries = slices.Clone(entries[:n])
	return nil
}

// Keep no pointers into provider strings, auth objects or response buffers.
// Unknown codes are rendered using only a validated HTTP status.
type attemptResult struct {
	target                   string
	ws                       WSTransportInfo
	sse                      bool
	index                    [16]byte
	ms                       int64 // Negative only when no duration was observed.
	number, status, upstream uint16
	outcome, code            uint8
}

const (
	attemptUnknown uint8 = iota
	attemptSuccess
	attemptFailed
)

var attemptOutcomes = [...]string{attemptUnknown: "unknown", attemptSuccess: "success", attemptFailed: "failed"}

var attemptErrorCodes = [...]string{
	"", "rate_limit_exceeded", "usage_limit_reached", "insufficient_quota",
	"credential_quota", "transient_rate_limit", "resource_exhausted",
	"storage_server_busy", "server_error", "internal_server_error",
	"overloaded_error", "service_unavailable", "bad_gateway", "gateway_timeout",
	"request_canceled", "request_deadline_exceeded", "request_timeout",
	"connection_error", "timeout", "empty_stream", "stream_error",
	"invalid_request_error", "model_not_found", "context_length_exceeded",
	"invalid_api_key", "authentication_error", "permission_denied",
	"content_filter", "reasoning_deadline_exceeded",
	"image_request_timeout", "image_bootstrap_timeout", "image_bootstrap_network",
	"moderation_blocked", "chatgpt_web_image_quota", "chatgpt_web_upload_rate_limit",
}

func newAttemptResult(v AttemptDetail) attemptResult {
	r := attemptResult{
		number: v.Number, ms: -1, sse: v.UpstreamTransport == "sse",
		ws: WSTransportInfo{
			UpstreamTransport: parseWSTransport(v.UpstreamTransport),
			WSTransfer:        v.WSTransfer, WSConnection: v.WSConnection,
			WSRecovery: v.WSRecovery, WSRecoveryReason: v.WSRecoveryReason,
			WSInterrupt: v.WSInterrupt,
		},
	}
	if r.sse {
		r.ws.UpstreamTransport = WSTransportHTTP
	}
	if validAttemptIndex(v.AuthIndex) {
		copy(r.index[:], v.AuthIndex)
	}
	if v.DurationMS != nil && *v.DurationMS >= 0 {
		r.ms = *v.DurationMS
	}
	if v.StatusCode >= 100 && v.StatusCode <= 599 {
		r.status = uint16(v.StatusCode)
	}
	switch v.Outcome {
	case "success":
		r.outcome = attemptSuccess
	case "failed":
		r.outcome = attemptFailed
		if v.UpstreamStatusCode >= 100 && v.UpstreamStatusCode <= 599 && v.UpstreamStatusCode != v.StatusCode {
			r.upstream = uint16(v.UpstreamStatusCode)
		}
		for i, code := range attemptErrorCodes {
			if v.ErrorCode == code {
				r.code = uint8(i)
				break
			}
		}
	}
	return r
}

func validAttemptIndex(s string) bool {
	if len(s) != 16 {
		return false
	}
	for i := range len(s) {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func (r attemptResult) detail() AttemptDetail {
	v := AttemptDetail{
		Number: r.number, StatusCode: int(r.status), UpstreamStatusCode: int(r.upstream),
		UpstreamTarget: r.target, UpstreamTransport: r.transport(),
		WSTransfer: r.ws.WSTransfer, WSConnection: r.ws.WSConnection,
		WSRecovery: r.ws.WSRecovery, WSRecoveryReason: r.ws.WSRecoveryReason,
		WSInterrupt: r.ws.WSInterrupt,
	}
	if r.index[0] != 0 {
		v.AuthIndex = string(r.index[:])
	}
	if r.ms >= 0 {
		ms := r.ms
		v.DurationMS = &ms
	}
	v.Outcome = attemptOutcomes[r.outcome]
	if r.outcome == attemptFailed {
		var buf [32]byte
		v.ErrorCode = string(r.appendErrorCode(buf[:0]))
	}
	return v
}

func (r attemptResult) appendErrorCode(b []byte) []byte {
	if r.code != 0 {
		return append(b, attemptErrorCodes[r.code]...)
	}
	if r.status >= 400 {
		return strconv.AppendUint(append(b, "http_"...), uint64(r.status), 10)
	}
	return append(b, "request_failed"...)
}

// Use a monotonic offset so each request needs only one duration for its clock.
var attemptClockOrigin = time.Now()

// The first result lives inline under the diagnostics lock. An abandoned
// dispatch has no measured duration, even if another one starts much later.
type attemptTrace struct {
	started time.Duration
	first   attemptResult
	history *AttemptHistory
}

func (t *attemptTrace) finish(number uint16, index string, failed bool, status, upstream int, code string, attempt *executionAttempt) *AttemptHistory {
	previous := t.first
	if h := t.history; h != nil {
		previous = h.entries[len(h.entries)-1]
	}
	v := AttemptDetail{
		Number: number, AuthIndex: index, Outcome: "success",
		StatusCode: status, UpstreamStatusCode: upstream, ErrorCode: code,
	}
	if failed {
		v.Outcome = "failed"
	}
	r := newAttemptResult(v)
	r.target, r.ws, r.sse = attempt.target, attempt.ws, attempt.sse
	if previous.number == number {
		// The manager may observe a stream error before the reporter. Fill
		// missing evidence only, without moving the original finish time.
		r = previous.supplement(r)
		if previous == r {
			return t.history
		}
	} else {
		r.ms = max(0, (time.Since(attemptClockOrigin) - t.started).Milliseconds())
	}
	if number == 1 {
		t.first = r
		return nil
	}
	t.history = t.freeze(r)
	return t.history
}

func (r attemptResult) supplement(other attemptResult) attemptResult {
	if r.outcome != attemptFailed || other.outcome != attemptFailed ||
		(r.index[0] != 0 && other.index[0] != 0 && r.index != other.index) ||
		(r.status != 0 && other.status != 0 && r.status != other.status) {
		return r
	}
	if r.index[0] == 0 {
		r.index = other.index
	}
	if r.target == "" {
		r.target = other.target
	}
	if other.ws.UpstreamTransport != 0 {
		r.ws.UpstreamTransport = other.ws.UpstreamTransport
		r.sse = other.sse
	}
	if other.ws.WSRecovery != 0 {
		r.ws.WSRecovery = other.ws.WSRecovery
	}
	if other.ws.WSTransfer != 0 {
		r.ws.WSTransfer = other.ws.WSTransfer
	}
	if other.ws.WSConnection != 0 {
		r.ws.WSConnection = other.ws.WSConnection
	}
	if other.ws.WSInterrupt != 0 {
		r.ws.WSInterrupt = other.ws.WSInterrupt
	}
	if other.ws.WSRecoveryReason != 0 {
		r.ws.WSRecoveryReason = other.ws.WSRecoveryReason
	}
	if r.status == 0 {
		r.status = other.status
	}
	if r.upstream == 0 {
		r.upstream = other.upstream
	}
	if r.upstream == r.status {
		r.upstream = 0
	}
	if r.code == 0 {
		r.code = other.code
	}
	return r
}

// Copy only the first and most recent attempts. Earlier publications and
// bootstrap rounds may still be reading the preceding snapshot.
func (t *attemptTrace) freeze(last attemptResult) *AttemptHistory {
	n := min(int(last.number), maxAttemptDetails)
	entries := make([]attemptResult, n)
	entries[0] = t.first
	if entries[0].number == 0 {
		entries[0] = attemptResult{number: 1, ms: -1}
	}
	for i := 1; i < n-1; i++ {
		entries[i] = attemptResult{number: last.number - uint16(n-1-i), ms: -1}
	}
	if t.history != nil {
		for _, r := range t.history.entries[1:] {
			if i := n - 1 - int(last.number-r.number); i > 0 {
				entries[i] = r
			}
		}
	}
	entries[n-1] = last
	return &AttemptHistory{entries: entries}
}

// MatchesTarget applies the query's case-folding rules without materializing
// each attempt as an exported detail or creating normalized copies of URLs.
func (h *AttemptHistory) MatchesTarget(match func(string) bool) bool {
	if h == nil || match == nil {
		return false
	}
	for i := range h.entries {
		if target := h.entries[i].target; target != "" && match(target) {
			return true
		}
	}
	return false
}

func (r attemptResult) transport() string {
	if r.sse {
		return "sse"
	}
	return r.ws.UpstreamTransport.String()
}

func (r attemptResult) appendProtocol(b []byte) []byte {
	add := func(key, value string) {
		if value != "" {
			b = append(b, `,"`...)
			b = append(b, key...)
			b = append(b, `":"`...)
			b = append(b, value...)
			b = append(b, '"')
		}
	}
	add("upstream_transport", r.transport())
	add("ws_transfer", r.ws.WSTransfer.String())
	add("ws_connection", r.ws.WSConnection.String())
	add("ws_recovery", r.ws.WSRecovery.String())
	add("ws_recovery_reason", r.ws.WSRecoveryReason.String())
	add("ws_interrupt", r.ws.WSInterrupt.String())
	return b
}

// HasProtocol reports whether any attempt used the transport or recovery mode.
func (h *AttemptHistory) HasProtocol(transport string, recovery WSRecovery) bool {
	if h == nil {
		return false
	}
	for _, step := range h.entries {
		if transport != "" && step.transport() == transport || recovery != 0 && step.ws.WSRecovery == recovery {
			return true
		}
	}
	return false
}

// ChangedTarget compares only observed endpoints. Gaps are unknown.
func (h *AttemptHistory) ChangedTarget() bool {
	if h == nil {
		return false
	}
	first := ""
	for _, step := range h.entries {
		if step.target == "" {
			continue
		}
		if first != "" && first != step.target {
			return true
		}
		first = step.target
	}
	return false
}

// HasWSRecovery includes interruption evidence on any recorded attempt.
func (h *AttemptHistory) HasWSRecovery() bool {
	if h == nil {
		return false
	}
	for _, step := range h.entries {
		w := step.ws
		if w.WSRecovery != 0 || w.WSRecoveryReason != 0 || w.WSInterrupt != 0 || w.WSTransfer == WSTransferClientReplay || w.WSTransfer == WSTransferReplay || w.WSTransfer == WSTransferReplayRequired {
			return true
		}
	}
	return false
}
