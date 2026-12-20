package usage

import (
	"encoding/json"
	"strings"
	"testing"
	"unsafe"
)

func TestExecutionInfoWireValues(t *testing.T) {
	type detail struct {
		Execution ExecutionInfo `json:"execution,omitzero"`
	}
	// All transport and recovery codes must fit the same alignment unit.
	if sz := unsafe.Sizeof(ExecutionInfo{}); sz > 32 {
		t.Fatalf("execution metadata is %d bytes", sz)
	}
	raw, err := json.Marshal(detail{})
	if err != nil || string(raw) != "{}" {
		t.Fatalf("empty metadata: %s %v", raw, err)
	}
	original := detail{ExecutionInfo{ClientEffort: EffortLow, ClientUpdate: EffortHigh, OutboundEffort: EffortLow,
		OutboundUpdate: EffortHigh, ResponseEffort: EffortLow, EffortSource: SourceUpdate, Transform: TransformNormalized,
		Status: StatusIncomplete, IncompleteReason: IncompleteTokens,
		Attempts: 3, CredentialSwitches: 1}}
	raw, err = json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{`"client_effort":"low"`, `"outbound_update":"high"`, `"response_effort":"low"`, `"effort_source":"update"`, `"attempts":3`, `"incomplete_reason":"max_output_tokens"`} {
		if !strings.Contains(string(raw), field) {
			t.Errorf("%s missing %s", raw, field)
		}
	}
	var restored detail
	if err = json.Unmarshal(raw, &restored); err != nil || restored != original {
		t.Fatalf("round trip: %+v, %v", restored, err)
	}
}

func TestExecutionIncompleteReasonCodes(t *testing.T) {
	// Preserve the existing ordinals, including the fallback used by older records.
	for code, tc := range []struct {
		reason IncompleteReason
		name   string
	}{
		{IncompleteUnset, ""},
		{IncompleteDeadline, "reasoning_deadline_exceeded"},
		{IncompleteTokens, "max_output_tokens"},
		{IncompleteFilter, "content_filter"},
		{IncompleteOther, "other"},
		{IncompleteSteered, "steered"},
		{IncompleteInterrupted, "interrupted"},
		{IncompleteMaxMessages, "max_messages"},
	} {
		if int(tc.reason) != code || tc.reason.String() != tc.name {
			t.Fatalf("code %d: got %d %q, want %q", code, tc.reason, tc.reason.String(), tc.name)
		}
		want := ExecutionInfo{Status: StatusIncomplete, IncompleteReason: tc.reason}
		data, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		var got ExecutionInfo
		if err := json.Unmarshal(data, &got); err != nil || got != want {
			t.Fatalf("round trip %s: got %+v, err %v", data, got, err)
		}
	}
}

func TestExecutionIncompleteReasonLegacyAndUnknown(t *testing.T) {
	for _, tc := range []struct{ input, want string }{
		{`{"status":"incomplete"}`, `{"status":"incomplete"}`},
		{`{"incomplete_reason":"other"}`, `{"incomplete_reason":"other"}`},
		{`{"incomplete_reason":" INTERRUPTED "}`, `{"incomplete_reason":"interrupted"}`},
		{`{"incomplete_reason":"steered-private-payload"}`, `{"incomplete_reason":"other"}`},
	} {
		var record ExecutionInfo
		if err := json.Unmarshal([]byte(tc.input), &record); err != nil {
			t.Fatal(err)
		}
		if data, err := json.Marshal(record); err != nil || string(data) != tc.want {
			t.Fatalf("re-encoded %s as %s, want %s, err %v", tc.input, data, tc.want, err)
		}
	}
}

func TestExecutionWSTransportWireValues(t *testing.T) {
	for _, tc := range []struct {
		execution ExecutionInfo
		wire      string
	}{
		{ExecutionInfo{}, `{}`},
		{ExecutionInfo{Attempts: 1}, `{"attempts":1}`},
		{ExecutionInfo{ClientTransport: WSTransportWebSocket}, `{"client_transport":"websocket"}`},
		{
			ExecutionInfo{ClientTransport: WSTransportHTTP, UpstreamTransport: WSTransportWebSocket,
				WSTransfer: WSTransferFull, WSConnection: WSConnectionNew, WSRecovery: WSRecoveryReconnected},
			`{"client_transport":"http","upstream_transport":"websocket","ws_transfer":"full","ws_connection":"new","ws_recovery":"reconnected"}`,
		},
		{
			ExecutionInfo{WSTransfer: WSTransferIncremental, WSConnection: WSConnectionReused},
			`{"ws_transfer":"incremental","ws_connection":"reused"}`,
		},
		{
			ExecutionInfo{WSTransfer: WSTransferReplay, WSRecovery: WSRecoverySwitched},
			`{"ws_transfer":"replay","ws_recovery":"switched"}`,
		},
		{
			ExecutionInfo{UpstreamTransport: WSTransportHTTP, WSRecovery: WSRecoveryFallback},
			`{"upstream_transport":"http","ws_recovery":"fallback"}`,
		},
		{
			ExecutionInfo{WSTransfer: WSTransferReplayRequired, WSRecovery: WSRecoveryReplayRequested},
			`{"ws_transfer":"replay_required","ws_recovery":"replay_requested"}`,
		},
	} {
		data, err := json.Marshal(tc.execution)
		if err != nil || string(data) != tc.wire {
			t.Fatalf("marshal: got %s, %v, want %s", data, err, tc.wire)
		}
		var restored ExecutionInfo
		if err := json.Unmarshal(data, &restored); err != nil || restored != tc.execution {
			t.Fatalf("round trip: got %+v, %v, want %+v", restored, err, tc.execution)
		}
	}
}

func TestExecutionWSTransportRejectsUnknownValues(t *testing.T) {
	var record Record
	input := `{"upstream_transport":"sse","execution":{"attempts":2,"client_transport":"sse","upstream_transport":"sse","ws_transfer":"private-message","ws_connection":"private-id","ws_recovery":"future"}}`
	if err := json.Unmarshal([]byte(input), &record); err != nil {
		t.Fatal(err)
	}
	if record.UpstreamTransport != TransportSSE || record.Execution != (ExecutionInfo{Attempts: 2}) {
		t.Fatalf("unexpected transport evidence: %+v", record.Execution)
	}
}

func TestExecutionInfoUntrustedValues(t *testing.T) {
	var e ExecutionInfo
	err := json.Unmarshal([]byte(`{"status":"unknown-result","client_effort":"secret-untrusted","response_effort":" LOW ","incomplete_reason":"untrusted","deadline_reason":"new-event"}`), &e)
	if err != nil || e.Status != StatusUnset || e.ClientEffort != EffortUnknown || e.ResponseEffort != EffortLow || e.IncompleteReason != IncompleteOther || e.DeadlineReason != DeadlineUnset {
		t.Fatal(e, err)
	}
	data, err := json.Marshal(e)
	if err != nil || strings.Contains(string(data), "untrusted") {
		t.Fatal(string(data), err)
	}
	if err = json.Unmarshal([]byte(`{"attempts":65536}`), &e); err == nil {
		t.Fatal("accepted overflowing attempts")
	}
}

func TestPersistentEvidenceWireValues(t *testing.T) {
	if size := unsafe.Sizeof(PersistentInfo{}); size != 8 {
		t.Fatalf("unexpected bytes per usage detail: %d", size)
	}
	var r Record
	b, err := json.Marshal(r)
	if err != nil || strings.Contains(string(b), `"persistent"`) {
		t.Fatalf("unexpected empty evidence %v", err)
	}
	r.Persistent = PersistentInfo{Client: PersistentCodex, Outbound: PersistentResponses, Response: PersistentExplicit, Sent: true, ClientRenewal: true, OutboundRenewal: true, Clock: true, ClientClock: true}
	b, err = json.Marshal(r)
	if err != nil || !strings.Contains(string(b), `"persistent":{"client":"codex","outbound":"responses","response":"explicit","sent":true`) {
		t.Fatalf("invalid wire evidence %s %v", b, err)
	}
	var restored Record
	if err = json.Unmarshal(b, &restored); err != nil || restored.Persistent != r.Persistent {
		t.Fatalf("roundtrip %+v %v", restored.Persistent, err)
	}
	if err = json.Unmarshal([]byte(`{"client":"future-mode","outbound":"conflict","response":"removed"}`), &restored.Persistent); err != nil || restored.Persistent.Client != PersistentUnset || restored.Persistent.Outbound != PersistentConflict || restored.Persistent.Response != PersistentUnset {
		t.Fatalf("unknown enum: %+v", restored.Persistent)
	}
}

func TestExecutionWebsocketRecoveryRoundTrip(t *testing.T) {
	for _, wire := range []string{
		`{"ws_transfer":"incremental","ws_connection":"reused","ws_recovery":"resumed","ws_recovery_reason":"interrupted"}`,
		`{"ws_transfer":"client_replay","ws_recovery_reason":"parent_missing"}`,
		`{"ws_connection":"new","ws_recovery":"reconnected","ws_recovery_reason":"upstream_disconnected"}`,
		`{"ws_interrupt":"accepted"}`, `{"ws_interrupt":"requested"}`, `{"ws_interrupt":"rejected"}`, `{"ws_interrupt":"local_cancel"}`,
	} {
		var e ExecutionInfo
		if err := json.Unmarshal([]byte(wire), &e); err != nil {
			t.Fatal(err)
		}
		if raw, err := json.Marshal(e); err != nil || string(raw) != wire {
			t.Fatalf("roundtrip=%s err=%v expected=%s", raw, err, wire)
		}
	}
	var unknown ExecutionInfo
	if err := json.Unmarshal([]byte(`{"ws_interrupt":"sensitive-notes","ws_recovery_reason":"arbitrary-id"}`), &unknown); err != nil || unknown != (ExecutionInfo{}) {
		t.Fatal("arbitrary WS detail retained")
	}
	t.Logf("ExecutionInfo bytes=%d", unsafe.Sizeof(ExecutionInfo{}))
}
