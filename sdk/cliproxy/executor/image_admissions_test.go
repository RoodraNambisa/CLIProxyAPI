package executor

import (
	"testing"
	"time"
)

func TestIndependentImageAdmissions(t *testing.T) {
	a, b := NewImageAdmissions(), NewImageAdmissions()
	a.Configure(1, 0, 1)
	b.Configure(2, 0, 2)
	a.ConfigureRuntime(1, 1, 1)
	b.ConfigureRuntime(2, 2, 2)
	release, err := a.AcquireExecution(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := a.AcquireExecution(t.Context(), 0); !IsImageExecutionCapacityError(err) {
		t.Fatalf("missing capacity error: %v", err)
	}
	peer, err := b.AcquireExecution(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer peer()
	poll, err := b.AcquirePoll(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer poll()
	a.Configure(3, 0, 3)
	a.ConfigureRuntime(3, 3, 3)
	a.PhaseObserver().ObserveRequestPhase(ImagePhaseRequestTotal, 2*time.Millisecond)
	if a.ExecutionSnapshot().Active != 1 || b.ExecutionSnapshot().Limit != 2 || b.ExecutionSnapshot().Active != 1 || a.PollSnapshot().Active != 0 || b.PollSnapshot().Active != 1 {
		t.Fatal("admission leaked between owners")
	}
	if a.PhaseSnapshot()[ImagePhaseRequestTotal].Count != 1 || b.PhaseSnapshot()[ImagePhaseRequestTotal].Count != 0 {
		t.Fatal("phase observer shared between owners")
	}
}
