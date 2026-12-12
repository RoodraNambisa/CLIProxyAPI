package helps

import (
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageCorrelationPreservesLogID(t *testing.T) {
	for _, ids := range []usage.CorrelationIDs{{}, {SessionID: "s", ParentSessionID: "p", ClientRequestID: "client"}} {
		ctx := usage.WithCorrelation(logging.WithRequestID(t.Context(), "log-id"), ids)
		reporter := NewUsageReporter(ctx, "codex", "fixture", nil)
		for _, failed := range []bool{true, false} {
			r := reporter.buildRecord(usage.Detail{}, failed)
			if failed {
				populateUsageFailure(ctx, &r, nil)
			}
			if r.RequestID != "log-id" || r.CorrelationIDs != ids {
				t.Fatalf("wrong request association: %+v", r)
			}
		}
	}
}
