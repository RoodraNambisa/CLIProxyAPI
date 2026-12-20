package executor

import (
	"sync"
	"testing"
)

func TestObserveWSTransportPartialEvidence(t *testing.T) {
	ObserveWSTransport(nil, "websocket", "", "", "", "")
	ObserveWSTransport(t.Context(), "websocket", "", "", "", "")
	d := &RequestExecutionDiagnostics{}
	ctx := WithRequestExecutionDiagnostics(t.Context(), d)
	ObserveWSTransport(ctx, "http", "http", "private-content", "connection-id", "other")
	if got := d.Snapshot(); got != (RequestExecutionDiagnosticsSnapshot{}) {
		t.Fatalf("ordinary HTTP produced WS evidence: %+v", got)
	}
	ObserveWSTransport(ctx, "", "websocket", "full", "", "")
	ObserveWSTransport(ctx, "sse", "", "", "new", "reconnected")
	ObserveWSTransport(ctx, "", "invalid", "replay", "private-id", "unknown")
	want := WSTransportInfo{
		ClientTransport: WSTransportHTTP, UpstreamTransport: WSTransportWebSocket,
		WSTransfer: WSTransferReplay, WSConnection: WSConnectionNew, WSRecovery: WSRecoveryReconnected,
	}
	if got := d.Snapshot(); got != (RequestExecutionDiagnosticsSnapshot{WSTransportInfo: want}) {
		t.Fatalf("lost partial observations or invented dispatch: %+v", got)
	}
}

func TestObserveWSTransportAttemptOwnership(t *testing.T) {
	d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
	first := bindHistoryAttempt(t.Context(), d, slot, "a")
	ObserveWSTransport(first, "websocket", "websocket", "incremental", "reused", "reconnected")
	d.SetFailure("upstream", "server_error")
	MarkUpstreamAttempt(first)
	second := bindHistoryAttempt(t.Context(), d, slot, "b")
	MarkUpstreamAttempt(second)
	if got := d.Snapshot(); got.WSTransportInfo != (WSTransportInfo{}) || got.CredentialSwitches != 1 {
		t.Fatalf("retry inherited WS fields or inferred recovery from counts: %+v", got)
	}
	ObserveWSTransport(second, "websocket", "http", "", "", "fallback")
	d.SetFailure("upstream", "service_unavailable")
	d.ClearFailureForAttempt(first)
	ObserveWSTransport(first, "", "", "replay_required", "", "replay_requested")
	want := WSTransportInfo{ClientTransport: WSTransportWebSocket, UpstreamTransport: WSTransportHTTP, WSRecovery: WSRecoveryFallback}
	if got := d.Snapshot(); got.WSTransportInfo != want || got.ErrorCode != "service_unavailable" {
		t.Fatalf("late observation crossed bindings: %+v", got)
	}
	if got := d.SnapshotForAttempt(first); got.ErrorCode != "" || got.WSTransfer != WSTransferReplayRequired || got.WSRecovery != WSRecoveryReplayRequested {
		t.Fatalf("lost late evidence on original attempt: %+v", got)
	}
	next := d.ForBootstrapRetry()
	if got := next.Snapshot(); got.WSTransportInfo != (WSTransportInfo{}) || got.Attempts != 2 {
		t.Fatalf("bootstrap copied more than dispatch history: %+v", got)
	}
	// A successor may inherit the upstream context but owns fresh diagnostics.
	child := WithRequestExecutionDiagnostics(second, next)
	ObserveWSTransport(child, "", "", "full", "", "")
	if next.Snapshot().WSTransportInfo != (WSTransportInfo{WSTransfer: WSTransferFull}) || d.Snapshot().WSTransportInfo != want {
		t.Fatal("successor observations crossed request owners")
	}
}

func TestObserveWSTransportConcurrentStream(t *testing.T) {
	d, slot := &RequestExecutionDiagnostics{}, &AuthRequestSlot{}
	slot.SetDiagnostics(d)
	slot.Bind(&attemptTestReservation{})
	ctx, _ := WithRequestUsageAttempt(WithRequestExecutionDiagnostics(t.Context(), d))
	var workers sync.WaitGroup
	for range 16 {
		workers.Go(func() { ObserveWSTransport(ctx, "websocket", "", "", "", "") })
		workers.Go(func() { ObserveWSTransport(ctx, "", "websocket", "incremental", "reused", "") })
		workers.Go(func() { _ = d.SnapshotForAttempt(ctx) })
	}
	slot.Bind(&attemptTestReservation{})
	workers.Wait()
	want := WSTransportInfo{ClientTransport: WSTransportWebSocket, UpstreamTransport: WSTransportWebSocket,
		WSTransfer: WSTransferIncremental, WSConnection: WSConnectionReused}
	if got := d.SnapshotForAttempt(ctx); got.WSTransportInfo != want || d.Snapshot().WSTransportInfo != (WSTransportInfo{}) {
		t.Fatalf("stream token lost its binding: %+v", got)
	}
}

func TestObserveWSRecoveryIsBounded(t *testing.T) {
	d := &RequestExecutionDiagnostics{}
	slot := &AuthRequestSlot{}
	ctx := bindHistoryAttempt(t.Context(), d, slot, "first")
	ObserveWSRecovery(ctx, WSRecoveryReasonInterrupted, WSInterruptAccepted)
	ObserveWSRecovery(ctx, 0, WSInterruptRequested)
	ObserveWSRecovery(ctx, 255, 255)
	if e := d.Snapshot(); e.WSInterrupt != WSInterruptAccepted || e.WSRecoveryReason != WSRecoveryReasonInterrupted {
		t.Fatal("evidence overwritten")
	}
	next := bindHistoryAttempt(t.Context(), d, slot, "next")
	ObserveWSRecovery(ctx, WSRecoveryReasonParentMissing, 0)
	if e := d.SnapshotForAttempt(ctx); e.WSRecoveryReason != WSRecoveryReasonParentMissing {
		t.Fatal("late observation lost")
	}
	if e := d.SnapshotForAttempt(next); e.WSInterrupt != 0 || e.WSRecoveryReason != 0 {
		t.Fatal("evidence leaked across attempts")
	}
}
