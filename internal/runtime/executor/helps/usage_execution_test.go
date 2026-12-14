package helps

import (
	"context"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestExecutionEvidenceSeparatedFromInference(t *testing.T) {
	r := NewUsageReporter(t.Context(), "codex", "model", nil)
	r.execution = usage.ExecutionInfo{ClientEffort: usage.EffortLow, ClientUpdate: usage.EffortHigh, OutboundEffort: usage.EffortLow, OutboundUpdate: usage.EffortHigh, EffortSource: usage.SourceUpdate}
	r.responseExecution = usage.ExecutionInfo{ResponseEffort: usage.EffortLow, Status: usage.StatusCompleted}
	r.effort = "high"
	got := r.buildRecord(usage.Detail{}, false)
	if got.ReasoningEffort != "high" || got.Execution.OutboundUpdate != usage.EffortHigh || got.Execution.ResponseEffort != usage.EffortLow || got.Execution.Status != usage.StatusCompleted {
		t.Fatal(got.Execution)
	}
	aux, ok := r.buildAdditionalModelRecord("extra", usage.Detail{TotalTokens: 1})
	if !ok || aux.Execution != (usage.ExecutionInfo{}) {
		t.Fatal("auxiliary charge has independent execution metadata", aux.Execution)
	}
}

func TestExecutionRetainsOnlyApplicableDeadline(t *testing.T) {
	request := usage.ExecutionInfo{DeadlineAt: 100, DeadlineReason: usage.DeadlineInherited}
	reply := usage.ExecutionInfo{ResponsePersistent: true}
	if e := combineExecution(request, reply); e.DeadlineAt != 100 || e.DeadlineReason != usage.DeadlineInherited || !e.ResponsePersistent {
		t.Fatal(e)
	}
	reply.DeadlineAt, reply.DeadlineReason = 200, usage.DeadlineUpdated
	if e := combineExecution(request, reply); e.DeadlineAt != 200 || e.DeadlineReason != usage.DeadlineUpdated {
		t.Fatal(e)
	}
}

func TestUsageReporterDeliveryFailureOnlyCountsTerminalUsage(t *testing.T) {
	for _, end := range []bool{false, true} {
		name := "before_terminal"
		if end {
			name = "after_terminal"
		}
		t.Run(name, func(t *testing.T) {
			c := make(chan usage.Record, 2)
			usage.RegisterPlugin(&usageReporterTestPlugin{authID: t.Name(), records: c, done: t.Context().Done()})
			r := NewUsageReporter(t.Context(), "codex", "fixture", &auth.Auth{ID: t.Name()})
			r.Observe(usage.Detail{InputTokens: 3, OutputTokens: 4})
			want := int64(0)
			if end {
				want = 7
				r.ObserveCodexResponse([]byte(`{"type":"response.completed","response":{"status":"completed"}}`), "")
			}
			r.PublishDeliveryFailure(t.Context(), context.Canceled)
			r.EnsurePublished(t.Context())
			if err := usage.DefaultManager().Barrier(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(c) != 1 {
				t.Fatalf("expected one record, got %d", len(c))
			}
			if row := <-c; !row.Failed || row.Detail.TotalTokens != want || row.Execution.Status == usage.StatusCancelled {
				t.Fatalf("bad cancellation evidence %+v", row)
			}
		})
	}
}
