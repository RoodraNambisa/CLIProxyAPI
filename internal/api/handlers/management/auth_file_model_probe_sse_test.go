package management

import (
	"strings"
	"testing"
)

func TestModelProbeWaitsForCompleteSSEError(t *testing.T) {
	observer := modelProbeObserver{}
	if err := observer.observe([]byte("event: error\n"), true); err != nil {
		t.Fatalf("rejected error header before its data: %v", err)
	}
	err := observer.observe([]byte("data: {\"type\":\"error\",\"code\":\"stream_error\",\"message\":\"response protection is unavailable\"}\n\n"), true)
	if err == nil || !strings.Contains(err.Error(), "response protection is unavailable") {
		t.Fatalf("real error lost: %v", err)
	}
}

func TestModelProbeSSEAcrossEveryByteAndLineEnding(t *testing.T) {
	for _, ending := range []string{"\n", "\r\n", "\r"} {
		wire := strings.ReplaceAll("event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"OK\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n", "\n", ending)
		for split := 1; split < len(wire); split++ {
			observer := modelProbeObserver{}
			for _, part := range []string{wire[:split], wire[split:]} {
				if err := observer.observe([]byte(part), true); err != nil {
					t.Fatalf("split %d: %v", split, err)
				}
			}
			if err := observer.finishStream(); err != nil || !observer.finished || observer.text != "OK" {
				t.Fatalf("lost frame at split %d: %+v %v", split, observer, err)
			}
		}
		observer := modelProbeObserver{}
		for i := range wire {
			if err := observer.observe([]byte(wire[i:i+1]), true); err != nil {
				t.Fatal(err)
			}
		}
		if err := observer.finishStream(); err != nil || observer.text != "OK" {
			t.Fatalf("one-byte chunks failed: %v", err)
		}
	}
}

func TestModelProbeNativeLogicalLinesAndEOF(t *testing.T) {
	observer := modelProbeObserver{lineRecords: true}
	for _, part := range []string{"event: error", ": keepalive", `data: {"error":`, `data: {"code":"stream_error","type":"server_error","message":"response protection is unavailable"}}`} {
		if err := observer.observe([]byte(part), true); err != nil {
			t.Fatalf("closed unfinished event: %v", err)
		}
	}
	err := observer.finishStream()
	if err == nil {
		t.Fatal("error event became success")
	}
	details := probeErrorDetails(err)
	if details.Code != "stream_error" || details.Type != "server_error" || details.Message != "response protection is unavailable" {
		t.Fatalf("lost details: %+v", details)
	}
	orphan := modelProbeObserver{}
	if err := orphan.observe([]byte("event: error\n"), true); err != nil {
		t.Fatal(err)
	}
	if err := orphan.finishStream(); err == nil {
		t.Fatal("empty error event accepted")
	}
}

func TestModelProbeBareJSONAndBoundsRemainSupported(t *testing.T) {
	observer := modelProbeObserver{}
	if err := observer.observe([]byte(`{"type":"response.output_text.delta","delta":"OK"}`), true); err != nil {
		t.Fatal(err)
	}
	if err := observer.observe([]byte("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}"), true); err != nil {
		t.Fatal(err)
	}
	if err := observer.finishStream(); err != nil || observer.text != "OK" || !observer.finished {
		t.Fatalf("unterminated last event lost: %v", err)
	}
	bounded := modelProbeObserver{}
	if err := bounded.observe([]byte("data: "+strings.Repeat("x", 2*1024*1024)), true); err == nil {
		t.Fatal("unbounded input accepted")
	}
}

func TestModelProbeSplitHeaderOrDataPreservesReason(t *testing.T) {
	for _, lineRecords := range []bool{false, true} {
		wire := "event: error\r\ndata: {\"type\":\"error\",\"code\":\"invalid_value\",\"message\":\"bad input\"}\r\n\r\n"
		for i := 1; i < len(wire); i++ {
			obs := modelProbeObserver{lineRecords: lineRecords}
			var err error
			for _, piece := range []string{wire[:i], wire[i:]} {
				if err = obs.observe([]byte(piece), true); err != nil {
					break
				}
			}
			if err == nil {
				err = obs.finishStream()
			}
			if err == nil || probeErrorDetails(err).Message != "bad input" {
				t.Fatalf("lineRecords=%v split=%d: %v", lineRecords, i, err)
			}
		}
	}
}

func TestModelProbeNativeMixedFraming(t *testing.T) {
	for _, chunks := range [][]string{
		{"event: error", "data: {\"message\":\"try later\"}\n\n"},
		{"event: error\n", "data: {\"message\"", ":\"try later\"}\n\n"},
		{"event: error", "data: {\"message\"", ":\"try later\"}", ""},
		{"event: error", ": heartbeat", "data: {\"message\":\"try later\"}", ""},
	} {
		obs := modelProbeObserver{lineRecords: true}
		var err error
		for _, chunk := range chunks {
			if err = obs.observe([]byte(chunk), true); err != nil {
				break
			}
		}
		if err == nil {
			err = obs.finishStream()
		}
		if err == nil || probeErrorDetails(err).Message != "try later" {
			t.Errorf("chunks=%q: %v", chunks, err)
		}
	}
}
