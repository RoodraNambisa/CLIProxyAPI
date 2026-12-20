package helps

import (
	"context"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func streamDeliveryRecords(t *testing.T) func(int) []usage.Record {
	t.Helper()
	records := make(chan usage.Record, 8)
	usage.RegisterPlugin(&usageReporterTestPlugin{authID: t.Name(), records: records, done: t.Context().Done()})
	return func(want int) []usage.Record {
		t.Helper()
		if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(records) != want {
			t.Fatalf("got %d usage records, want %d", len(records), want)
		}
		rows := make([]usage.Record, want)
		for i := range rows {
			rows[i] = <-records
		}
		return rows
	}
}

func TestUsageReporterStreamDeliveryAfterRetry(t *testing.T) {
	for _, order := range []string{"finish-first", "commit-first"} {
		t.Run(order, func(t *testing.T) {
			read := streamDeliveryRecords(t)
			ctx, delivery := usage.WithStreamDelivery(t.Context())
			diagnostics := &executor.RequestExecutionDiagnostics{}
			outcome := executor.NewBootstrapUsageOutcome()
			ctx = executor.WithRequestUsageOutcome(executor.WithRequestExecutionDiagnostics(ctx, diagnostics), outcome)
			slot := &executor.AuthRequestSlot{}
			slot.SetDiagnostics(diagnostics)
			attempt := func(id string) (context.Context, *UsageReporter) {
				slot.BindCredential(&usageReporterTestReservation{consumed: true}, id)
				child, _ := executor.WithRequestUsageAttempt(ctx)
				child = executor.WithUpstreamAttemptSlot(child, slot)
				executor.MarkUpstreamAttempt(child)
				return child, NewUsageReporter(child, "codex", "fixture", &auth.Auth{ID: t.Name()}, true)
			}
			first, a := attempt("first")
			a.ObserveHTTPResponse(503, nil)
			a.PublishFailureWithUsage(first, usage.Detail{TotalTokens: 99}, diagnosticStatusError{503, "busy"})
			second, b := attempt("second")
			b.ObserveHTTPResponse(200, nil)
			b.ObserveCodexResponse([]byte(`{"type":"response.completed","response":{"status":"completed"}}`), "")
			text, image := int64(1), int64(7)
			b.Observe(usage.Detail{InputTokens: 3, CachedTokens: 1, OutputTokens: 2, ReasoningTokens: 1, ModalityTokens: usage.ModalityTokens{TextOutputTokens: &text}})
			b.ObserveAdditionalModel("image", usage.Detail{OutputTokens: 7, ModalityTokens: usage.ModalityTokens{ImageOutputTokens: &image}})
			b.EnsurePublished(second)
			text, image = 0, 0
			if order == "finish-first" {
				delivery.Finish(502)
			} else {
				outcome.CommitBootstrap()
			}
			read(0)
			outcome.CommitBootstrap()
			delivery.Finish(502)
			delivery.Finish(0)
			b.PublishDeliveryFailure(second, context.Canceled)
			rows := read(2)
			r, aux := rows[0], rows[1]
			if !r.Failed || r.FailureStage != "delivery" || r.ErrorCode != "stream_delivery_failed" || r.StatusCode != 502 ||
				r.UpstreamStatusCode != 200 || r.Execution.Status != usage.StatusCompleted || !r.UpstreamCommitted || !r.AuthRequestSlotConsumed {
				t.Fatalf("incorrect outcome: failed=%v stage=%q status=%d upstream=%d execution=%+v", r.Failed, r.FailureStage, r.StatusCode, r.UpstreamStatusCode, r.Execution)
			}
			if r.Execution.Attempts != 2 || r.Execution.CredentialSwitches != 1 || r.AttemptDetails.Len() != 2 ||
				r.AttemptDetails.At(0).StatusCode != 503 || r.AttemptDetails.At(1).Outcome != "success" || r.AttemptDetails.At(1).StatusCode != 200 {
				t.Fatal("delivery changed upstream retry history")
			}
			if r.Auxiliary || r.Detail.TotalTokens != 5 || r.Detail.CachedTokens != 1 || r.Detail.ReasoningTokens != 1 ||
				!aux.Auxiliary || aux.Failed || aux.Model != "image" || aux.Detail.TotalTokens != 7 || aux.Execution != (usage.ExecutionInfo{}) {
				t.Fatal("delivery changed token accounting or auxiliary allocations")
			}
			if r.Detail.TextOutputTokens == nil || *r.Detail.TextOutputTokens != 1 || aux.Detail.ImageOutputTokens == nil || *aux.Detail.ImageOutputTokens != 7 {
				t.Fatal("delivery retained mutable token counters")
			}
		})
	}
}

func TestUsageReporterStreamDeliveryRetiredBootstrap(t *testing.T) {
	read := streamDeliveryRecords(t)
	ctx, delivery := usage.WithStreamDelivery(t.Context())
	round := func(tokens int64) *executor.RequestUsageOutcome {
		outcome := executor.NewBootstrapUsageOutcome()
		child, _ := executor.WithRequestUsageAttempt(executor.WithRequestUsageOutcome(ctx, outcome))
		child = executor.WithUpstreamAttempt(child)
		executor.MarkUpstreamAttempt(child)
		reporter := NewUsageReporter(child, "codex", "fixture", &auth.Auth{ID: t.Name()}, true)
		reporter.Publish(child, usage.Detail{TotalTokens: tokens})
		return outcome
	}
	old, next := round(9), round(5)
	winner := old.ReplaceBootstrap(next)
	old.CommitBootstrap()
	winner.CommitBootstrap()
	read(0)
	delivery.Finish(0)
	if r := read(1)[0]; r.Failed || r.Detail.TotalTokens != 5 || r.StatusCode != 0 {
		t.Fatal("a superseded success reached the delivery scope")
	}
}

func TestUsageReporterStreamDeliveryPreservesUpstreamFailure(t *testing.T) {
	read := streamDeliveryRecords(t)
	ctx, delivery := usage.WithStreamDelivery(t.Context())
	turn := &executor.WebsocketTurn{TrackDelivery: true}
	ctx = executor.WithWebsocketTurn(executor.WithDownstreamWebsocket(ctx), turn)
	r := NewUsageReporter(ctx, "codex", "fixture", &auth.Auth{ID: t.Name()}, true)
	r.ObserveCodexResponse([]byte(`{"type":"response.failed","response":{"status":"failed"}}`), "")
	r.PublishFailureWithUsage(ctx, usage.Detail{TotalTokens: 7}, diagnosticStatusError{429, "limited"})
	read(0)
	turn.FinishDelivery(true)
	row := read(1)[0]
	if !row.Failed || row.StatusCode != 429 || row.FailureStage == "delivery" || row.Detail.TotalTokens != 7 ||
		row.Execution.Status != usage.StatusFailed || row.Execution.WSRecovery != usage.WSRecoveryReplayRequested {
		t.Fatal("delivery changed the upstream failure or replay decision")
	}
	delivery.Finish(408)
	read(0)
}

func TestUsageReporterStreamDeliverySteeringFailure(t *testing.T) {
	read := streamDeliveryRecords(t)
	ctx, delivery := usage.WithStreamDelivery(t.Context())
	ctx = executor.WithWebsocketTurn(executor.WithDownstreamWebsocket(ctx), &executor.WebsocketTurn{Steering: true})
	parent := NewUsageReporter(ctx, "codex", "fixture", &auth.Auth{ID: t.Name()}, true)
	parent.ObserveCodexResponse([]byte(`{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"steered"}}}`), "")
	parent.Publish(ctx, usage.Detail{TotalTokens: 3})
	read(0)
	child := NewUsageReporter(ctx, "codex", "fixture", &auth.Auth{ID: t.Name()}, true)
	child.SetRequestUsageOutcome(nil)
	read(0)
	delivery.ConfirmTerminal()
	delivery.Finish(499)
	child.PublishFailureWithUsage(ctx, usage.Detail{TotalTokens: 7}, diagnosticStatusError{429, "limited"})
	rows := read(2)
	if rows[0].Failed || rows[0].Detail.TotalTokens != 3 || rows[0].Execution.Status != usage.StatusIncomplete ||
		!rows[1].Failed || rows[1].StatusCode != 429 || rows[1].FailureStage == "delivery" || rows[1].Detail.TotalTokens != 7 {
		t.Fatal("successor failure replaced or reordered its parent's usage")
	}
}
