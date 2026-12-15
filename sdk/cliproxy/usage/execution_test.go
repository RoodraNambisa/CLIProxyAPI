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
	if sz := unsafe.Sizeof(ExecutionInfo{}); sz > 24 {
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
