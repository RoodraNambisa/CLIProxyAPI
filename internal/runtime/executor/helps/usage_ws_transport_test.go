package helps

import (
	"context"
	"errors"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageReporterWSTransportRetry(t *testing.T) {
	for _, scenario := range []string{"success", "failure", "late upstream failure", "canceled local retry"} {
		t.Run(scenario, func(t *testing.T) {
			records := make(chan usage.Record, 4)
			usage.RegisterPlugin(&usageReporterTestPlugin{authID: t.Name(), records: records, done: t.Context().Done()})
			d := &executor.RequestExecutionDiagnostics{}
			outcome := executor.NewBootstrapUsageOutcome()
			base := executor.WithRequestUsageOutcome(executor.WithRequestExecutionDiagnostics(t.Context(), d), outcome)
			slot := &executor.AuthRequestSlot{}
			slot.SetDiagnostics(d)
			bind := func(id string) (context.Context, *UsageReporter) {
				slot.BindCredential(&usageReporterTestReservation{}, id)
				ctx, _ := executor.WithRequestUsageAttempt(base)
				ctx = executor.WithUpstreamAttemptSlot(ctx, slot)
				return ctx, NewUsageReporter(ctx, "codex", "model", &auth.Auth{ID: t.Name()}, true)
			}

			first, a := bind("first")
			executor.MarkUpstreamAttempt(first)
			executor.ObserveWSTransport(first, "websocket", "websocket", "incremental", "reused", "reconnected")
			if scenario != "late upstream failure" {
				a.PublishFailure(first, errors.New("upstream failed"))
			}
			second, b := bind("second")
			want := usage.ExecutionInfo{Attempts: 2, CredentialSwitches: 1, ClientTransport: usage.WSTransportWebSocket}
			switch scenario {
			case "success":
				executor.MarkUpstreamAttempt(second)
				executor.ObserveWSTransport(second, "websocket", "http", "replay", "", "fallback")
				b.upstreamTransport = usage.TransportSSE
				b.ObserveAdditionalModel("extra", usage.Detail{TotalTokens: 1})
				b.Publish(second, usage.Detail{TotalTokens: 3})
				want.UpstreamTransport, want.WSTransfer, want.WSRecovery = usage.WSTransportHTTP, usage.WSTransferReplay, usage.WSRecoveryFallback
			case "failure":
				executor.MarkUpstreamAttempt(second)
				executor.ObserveWSTransport(second, "websocket", "websocket", "replay", "new", "switched")
				b.PublishFailureWithUsage(second, usage.Detail{TotalTokens: 2}, errors.New("retry failed"))
				outcome.FinalizeFailure()
				want.UpstreamTransport, want.WSTransfer = usage.WSTransportWebSocket, usage.WSTransferReplay
				want.WSConnection, want.WSRecovery = usage.WSConnectionNew, usage.WSRecoverySwitched
			case "late upstream failure":
				executor.ObserveWSTransport(second, "http", "websocket", "full", "", "")
				b.PublishFailure(second, errors.New("local failure"))
				outcome.FinalizeFailure()
				a.PublishFailure(first, errors.New("upstream failed"))
				want.Attempts, want.CredentialSwitches = 1, 0
				want.UpstreamTransport, want.WSTransfer = usage.WSTransportWebSocket, usage.WSTransferIncremental
				want.WSConnection, want.WSRecovery = usage.WSConnectionReused, usage.WSRecoveryReconnected
			case "canceled local retry":
				executor.ObserveWSTransport(second, "websocket", "", "", "", "")
				b.PublishDeliveryFailure(second, context.Canceled)
				outcome.FinalizeExecutionFailure(context.Canceled)
				want.Attempts, want.CredentialSwitches = 1, 0
			}

			// Bootstrap can commit after either attempt has received late events.
			executor.ObserveWSTransport(first, "", "", "full", "new", "")
			executor.ObserveWSTransport(second, "", "", "incremental", "reused", "")
			outcome.CommitBootstrap()
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(records) == 0 {
				t.Fatal("missing primary publication")
			}
			got := <-records
			if got.Execution != want || got.Failed != (scenario != "success") || got.Auxiliary {
				t.Fatalf("got execution %+v, failed=%v, want %+v", got.Execution, got.Failed, want)
			}
			if scenario == "success" {
				if got.UpstreamTransport != usage.TransportSSE || len(records) != 1 {
					t.Fatal("lost legacy transport or auxiliary allocation")
				}
				if aux := <-records; !aux.Auxiliary || aux.Execution != (usage.ExecutionInfo{}) {
					t.Fatal("auxiliary allocation inherited transport evidence")
				}
			}
			if len(records) != 0 {
				t.Fatal("superseded attempt published usage")
			}
		})
	}
}

func TestUsageReporterWSTransportReplayRequired(t *testing.T) {
	records := make(chan usage.Record, 2)
	usage.RegisterPlugin(&usageReporterTestPlugin{authID: t.Name(), records: records, done: t.Context().Done()})
	ctx := executor.WithRequestExecutionDiagnostics(t.Context(), &executor.RequestExecutionDiagnostics{})
	reporter := NewUsageReporter(ctx, "codex", "model", &auth.Auth{ID: t.Name()})
	executor.ObserveWSTransport(ctx, "websocket", "", "replay_required", "", "replay_requested")
	reporter.PublishFailure(ctx, executor.NewUpstreamWebsocketReplayRequiredError())
	if err := usage.DefaultManager().Barrier(t.Context()); err != nil || len(records) != 1 {
		t.Fatalf("records=%d, barrier=%v", len(records), err)
	}
	got := <-records
	want := usage.ExecutionInfo{ClientTransport: usage.WSTransportWebSocket, WSTransfer: usage.WSTransferReplayRequired, WSRecovery: usage.WSRecoveryReplayRequested, WSRecoveryReason: executor.WSRecoveryReasonParentMissing}
	if !got.Failed || got.UpstreamCommitted || got.Execution != want {
		t.Fatalf("unexpected local replay failure: %+v", got.Execution)
	}
}

func TestUsageReporterWSTransportDeliveryOrder(t *testing.T) {
	for _, name := range []string{"error-first", "close-first", "no-replay"} {
		t.Run(name, func(t *testing.T) {
			records := make(chan usage.Record, 2)
			usage.RegisterPlugin(&usageReporterTestPlugin{authID: t.Name(), records: records, done: t.Context().Done()})
			turn := &executor.WebsocketTurn{TrackDelivery: true}
			ctx := executor.WithWebsocketTurn(executor.WithDownstreamWebsocket(t.Context()), turn)
			ctx = executor.WithRequestExecutionDiagnostics(ctx, &executor.RequestExecutionDiagnostics{})
			reporter := NewUsageReporter(ctx, "codex", "model", &auth.Auth{ID: t.Name()})
			executor.ObserveWSTransport(ctx, "websocket", "websocket", "incremental", "reused", "")
			if name == "close-first" {
				turn.FinishDelivery(true)
			}
			reporter.PublishFailure(ctx, errors.New("fixture"))
			turn.FinishDelivery(name == "error-first")
			turn.FinishDelivery(false)
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil || len(records) != 1 {
				t.Fatalf("got %d records (%v)", len(records), err)
			}
			record := <-records
			if got := record.Execution; !record.Failed || got.WSTransfer != usage.WSTransferIncremental || (got.WSRecovery == usage.WSRecoveryReplayRequested) != (name != "no-replay") {
				t.Fatal(got)
			}
		})
	}
}
