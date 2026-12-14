package executor

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"unsafe"
)

func TestSteerReasoningRequiresAcceptedControl(t *testing.T) {
	first := SteerReasoning{Effort: 1, Update: 2}
	second := SteerReasoning{Effort: 3, Update: 4, Flags: 3}
	for _, tc := range []struct {
		name   string
		events []string
		want   SteerReasoning
	}{
		{"no acknowledgement", nil, SteerReasoning{}},
		{"first rejected", []string{"failed:a", "accepted:b"}, second},
		{"second rejected", []string{"accepted:a", "failed:b"}, first},
		{"withdrawn", []string{"accepted:a", "accepted:b", "failed:b"}, first},
		{"coalesced", []string{"accepted:a", "accepted:b"}, second},
		{"pending", []string{"accepted:a", "accepted:b", "pending:b"}, SteerReasoning{}},
		{"failed", []string{"failed:a", "failed:b"}, SteerReasoning{}},
		{"wrong parent", []string{"foreign:a"}, SteerReasoning{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			turn := WebsocketTurn{Steering: true}
			n := 0
			turn.BindWithSteerUsage(WebsocketBinding{}, func(raw []byte) ([]byte, SteerReasoning, error) {
				n++
				if n == 1 {
					return raw, first, nil
				}
				return raw, second, nil
			}, func([]byte) error { return nil }, SteerReasoning{})
			defer turn.Detach()
			turn.Observe("response.created", []byte(`{"response":{"id":"r1"}}`))
			for range 2 {
				body := []byte(`{"type":"response.steer","previous_response_id":"r1"}`)
				if err := turn.Submit(body, func(WebsocketBinding, bool) error { return nil }); err != nil {
					t.Fatal(err)
				}
				clear(body)
			}
			for _, event := range tc.events {
				kind, id, _ := strings.Cut(event, ":")
				parent := "r1"
				if kind == "foreign" {
					kind, parent = "accepted", "other"
				}
				payload := []byte(fmt.Sprintf(`{"steer":{"id":%q,"previous_response_id":%q}}`, id, parent))
				p := turn.Observe("response.steer."+kind, payload)
				if !p.Control || p.SteerReasoning != (SteerReasoning{}) {
					t.Fatal("control changed the active generation")
				}
			}
			turn.Observe("response.incomplete", nil)
			got := turn.Observe("response.created", []byte(`{"response":{"id":"r2"}}`))
			if !got.Successor || got.SteerReasoning != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
			if (turn.AcceptedSteerParent() == "r1") != (tc.want != (SteerReasoning{})) {
				t.Fatalf("unexpected accepted parent %q", turn.AcceptedSteerParent())
			}
			diagnostics := turn.SteerDiagnostics()
			if tc.want == (SteerReasoning{}) {
				if diagnostics != nil {
					t.Fatal("unconfirmed control counted as a dispatch")
				}
			} else if d := diagnostics.Snapshot(); d.Attempts != 1 || d.CredentialSwitches != 0 || !d.UpstreamCommitted || d.AuthRequestSlotConsumed {
				t.Fatalf("unexpected successor diagnostics: %+v", d)
			}
			turn.Observe("response.completed", nil)
			if p := turn.Observe("response.created", []byte(`{"response":{"id":"r3"}}`)); p.SteerReasoning != (SteerReasoning{}) {
				t.Fatal("reasoning leaked to a later turn")
			}
		})
	}
}

func TestSteerReasoningLocalFailuresDoNotReserveEvidence(t *testing.T) {
	for _, where := range []string{"prepare", "admission", "write", "interrupt"} {
		t.Run(where, func(t *testing.T) {
			denied := errors.New("fixture")
			turn := WebsocketTurn{Steering: true}
			prepares := 0
			turn.BindWithSteerUsage(WebsocketBinding{}, func(raw []byte) ([]byte, SteerReasoning, error) {
				prepares++
				if where == "prepare" {
					return nil, SteerReasoning{Update: 1}, denied
				}
				return raw, SteerReasoning{Update: 1}, nil
			}, func([]byte) error {
				if where == "write" {
					return denied
				}
				return nil
			}, SteerReasoning{})
			turn.Observe("response.created", []byte(`{"response":{"id":"r1"}}`))
			payload := `{"type":"response.steer","previous_response_id":"r1"}`
			if where == "interrupt" {
				payload = `{"type":"response.interrupt","response_id":"r1"}`
			}
			err := turn.Submit([]byte(payload), func(WebsocketBinding, bool) error {
				if where == "admission" {
					return denied
				}
				return nil
			})
			if (err == nil) != (where == "interrupt") || len(turn.submitted) != 0 || where == "interrupt" && prepares != 0 {
				t.Fatalf("err=%v prepares=%d queued=%d", err, prepares, len(turn.submitted))
			}
			turn.Observe("response.steer.accepted", []byte(`{"steer":{"id":"s","previous_response_id":"r1"}}`))
			turn.Observe("response.completed", nil)
			if p := turn.Observe("response.created", []byte(`{"response":{"id":"r2"}}`)); p.SteerReasoning != (SteerReasoning{}) {
				t.Fatal("local failure leaked into the successor")
			}
		})
	}
}

func TestSteerReasoningNoFrameOverhead(t *testing.T) {
	type priorProgress struct {
		SteerTier                                           *SteerServiceTier
		Control, Successor, Interrupted, Continue, Finished bool
		CorrelationIDs                                      CorrelationIDs
	}
	if unsafe.Sizeof(SteerReasoning{}) != 3 || unsafe.Sizeof(WebsocketProgress{}) != unsafe.Sizeof(priorProgress{}) {
		t.Fatalf("progress grew from %d to %d bytes", unsafe.Sizeof(priorProgress{}), unsafe.Sizeof(WebsocketProgress{}))
	}
	turn := &WebsocketTurn{}
	frame := []byte(`{"type":"response.output_text.delta","delta":"fixture"}`)
	if n := testing.AllocsPerRun(1000, func() { turn.Observe("response.output_text.delta", frame) }); n != 0 {
		t.Fatalf("ordinary delta allocated %v times", n)
	}
}

func TestSteerReasoningCannotCrossParent(t *testing.T) {
	for _, tc := range []struct {
		name, ack, created string
	}{
		{"mismatched response", `{"steer":{"id":"s","previous_response_id":"r1"}}`, `{"response":{"id":"r2","previous_response_id":"other"}}`},
		{"no steer id", `{"steer":{"previous_response_id":"r1"}}`, `{"response":{"id":"r2"}}`},
		{"malformed acknowledgement", `{"steer":{"id":"s","previous_response_id":"r1"}`, `{"response":{"id":"r2"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			turn := WebsocketTurn{Steering: true, InitialSteer: []byte(`{"previous_response_id":"r1"}`)}
			turn.BindWithSteerUsage(WebsocketBinding{}, nil, nil, SteerReasoning{Update: 2})
			turn.Observe("response.steer.accepted", []byte(tc.ack))
			p := turn.Observe("response.created", []byte(tc.created))
			if p.SteerReasoning != (SteerReasoning{}) || turn.AcceptedSteerParent() != "" {
				t.Fatalf("unmatched acknowledgement was applied: %+v", p)
			}
		})
	}

	turn := WebsocketTurn{Steering: true}
	turn.BindWithSteerUsage(WebsocketBinding{}, func(body []byte) ([]byte, SteerReasoning, error) {
		return body, SteerReasoning{Update: 1}, nil
	}, func([]byte) error { return nil }, SteerReasoning{})
	turn.Observe("response.created", []byte(`{"response":{"id":"r1"}}`))
	for range 2 {
		if err := turn.Submit([]byte(`{"type":"response.steer","previous_response_id":"r1"}`), func(WebsocketBinding, bool) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	turn.Observe("response.steer.accepted", []byte(`{"steer":{"id":"first","previous_response_id":"r1"}}`))
	turn.Observe("response.completed", nil)
	if p := turn.Observe("response.created", []byte(`{"response":{"id":"r2"}}`)); p.SteerReasoning.Update != 1 {
		t.Fatal("first acceptance was lost")
	}
	// A late sibling without an explicit parent must never be reassigned to r2.
	turn.Observe("response.steer.accepted", []byte(`{"steer":{"id":"late"}}`))
	turn.Observe("response.completed", nil)
	if p := turn.Observe("response.created", []byte(`{"response":{"id":"r3"}}`)); p.SteerReasoning != (SteerReasoning{}) || turn.AcceptedSteerParent() != "" {
		t.Fatalf("late sibling was reassigned: %+v parent=%s", p, turn.AcceptedSteerParent())
	}
}

func newSteerUsageTurn(t *testing.T) *WebsocketTurn {
	t.Helper()
	turn := &WebsocketTurn{Steering: true}
	var update uint8
	turn.BindWithSteerUsage(WebsocketBinding{}, func(body []byte) ([]byte, SteerReasoning, error) {
		update++
		return body, SteerReasoning{Update: update}, nil
	}, func([]byte) error { return nil }, SteerReasoning{})
	t.Cleanup(turn.Detach)
	body := []byte(`{"response":{"id":"r1"}}`)
	turn.Observe("response.created", body)
	clear(body)
	return turn
}

func submitUsageSteer(t *testing.T, turn *WebsocketTurn, parent, label string) {
	t.Helper()
	body := []byte(fmt.Sprintf(`{"type":"response.steer","previous_response_id":%q,"service_tier":%q}`, parent, label))
	if err := turn.SubmitWithUsage(body, func(WebsocketBinding, bool) error { return nil }, CorrelationIDs{ClientRequestID: label}); err != nil {
		t.Fatal(err)
	}
	clear(body)
}

func observeSteerReceipt(turn *WebsocketTurn, kind, parent, id string) WebsocketProgress {
	body := []byte(fmt.Sprintf(`{"steer":{"id":%q,"previous_response_id":%q}}`, id, parent))
	if parent == "" {
		body = []byte(fmt.Sprintf(`{"steer":{"id":%q}}`, id))
	}
	p := turn.Observe("response.steer."+kind, body)
	clear(body)
	return p
}

func turnWithLateSibling(t *testing.T) *WebsocketTurn {
	t.Helper()
	turn := newSteerUsageTurn(t)
	submitUsageSteer(t, turn, "r1", "chosen")
	submitUsageSteer(t, turn, "r1", "old")
	observeSteerReceipt(turn, "accepted", "r1", "s1")
	if !turn.Observe("response.incomplete", nil).Continue {
		t.Fatal("released before the successor")
	}
	p := turn.Observe("response.created", []byte(`{"response":{"id":"r2","previous_response_id":"r1"}}`))
	if !p.Successor || p.CorrelationIDs.ClientRequestID != "chosen" || p.SteerReasoning.Update != 1 || turn.AcceptedSteerParent() != "r1" {
		t.Fatalf("wrong first successor: %+v", p)
	}
	return turn
}

func TestSteerLateSiblingRelease(t *testing.T) {
	for _, kind := range []string{"failed", "accepted", "pending"} {
		for _, parent := range []string{"r1", ""} {
			for _, ended := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/parent=%s/ended=%t", kind, parent, ended), func(t *testing.T) {
					turn := turnWithLateSibling(t)
					if ended && !turn.Observe("response.completed", nil).Continue {
						t.Fatal("stopped before the outstanding receipt")
					}
					p := observeSteerReceipt(turn, kind, parent, "s2")
					if !p.Control || p.Finished != ended || p.Successor {
						t.Fatalf("late receipt: %+v", p)
					}
					if _, waiting := turn.Binding(); waiting != "" {
						t.Fatalf("stale input requirement %q", waiting)
					}
					if !ended {
						if turn.AcceptedSteerParent() != "r1" || turn.Observe("response.completed", nil).Continue {
							t.Fatal("late receipt changed the active response or held its slot")
						}
					}
					next := turn.Observe("response.created", []byte(`{"response":{"id":"r3"}}`))
					if next.CorrelationIDs != (CorrelationIDs{}) || next.SteerTier != nil || next.SteerReasoning != (SteerReasoning{}) || turn.SteerDiagnostics() != nil {
						t.Fatalf("late sibling escaped: %+v", next)
					}
				})
			}
		}
	}
}

func TestSteerLateSiblingAndFreshSubmission(t *testing.T) {
	for _, tc := range []struct {
		name, oldParent, freshParent string
		ack, lateFirst               bool
	}{
		{"old first", "r1", "r2", true, true},
		{"wire order without parents", "", "", true, true},
		{"fresh first", "r1", "r2", true, false},
		{"no acknowledgement", "r1", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			turn := turnWithLateSibling(t)
			submitUsageSteer(t, turn, "r2", "fresh")
			if tc.lateFirst {
				observeSteerReceipt(turn, "failed", tc.oldParent, "s2")
			}
			if !turn.Observe("response.incomplete", nil).Continue {
				t.Fatal("lost fresh submission")
			}
			if tc.ack {
				if p := observeSteerReceipt(turn, "accepted", tc.freshParent, "s3"); p.Finished {
					t.Fatal("accepted control did not wait for its successor")
				}
				if !tc.lateFirst {
					observeSteerReceipt(turn, "pending", tc.oldParent, "s2")
				}
			}
			next := turn.Observe("response.created", []byte(`{"response":{"id":"r3","previous_response_id":"r2"}}`))
			if !next.Successor || next.CorrelationIDs.ClientRequestID != "fresh" || next.SteerTier == nil || next.SteerTier.Client != "fresh" {
				t.Fatalf("wrong control: %+v", next)
			}
			if tc.ack {
				if next.SteerReasoning.Update != 3 || turn.AcceptedSteerParent() != "r2" || turn.SteerDiagnostics().Snapshot().Attempts != 1 {
					t.Fatalf("lost acknowledgement: %+v", next)
				}
			} else {
				if next.SteerReasoning != (SteerReasoning{}) || turn.AcceptedSteerParent() != "" || turn.SteerDiagnostics() != nil {
					t.Fatalf("submission counted as acceptance: %+v", next)
				}
				observeSteerReceipt(turn, "failed", tc.oldParent, "s2")
			}
			if turn.Observe("response.completed", nil).Continue {
				t.Fatal("settled controls still occupy a slot")
			}
		})
	}
}

func TestSteerRepeatedReceiptsDoNotConsumeSiblings(t *testing.T) {
	turn := newSteerUsageTurn(t)
	for _, label := range []string{"rejected", "withdrawn", "chosen", "late", "last"} {
		submitUsageSteer(t, turn, "r1", label)
	}
	observeSteerReceipt(turn, "failed", "r1", "rejected")
	observeSteerReceipt(turn, "failed", "r1", "rejected")
	observeSteerReceipt(turn, "accepted", "", "rejected")
	observeSteerReceipt(turn, "accepted", "r1", "withdrawn")
	observeSteerReceipt(turn, "failed", "r1", "withdrawn")
	observeSteerReceipt(turn, "failed", "", "withdrawn")
	observeSteerReceipt(turn, "accepted", "r1", "chosen")
	observeSteerReceipt(turn, "accepted", "", "chosen")
	turn.Observe("response.completed", nil)
	next := turn.Observe("response.created", []byte(`{"response":{"id":"r2"}}`))
	if next.CorrelationIDs.ClientRequestID != "chosen" || next.SteerReasoning.Update != 3 {
		t.Fatalf("duplicate consumed a control: %+v", next)
	}
	submitUsageSteer(t, turn, "r2", "fresh")
	observeSteerReceipt(turn, "failed", "r1", "chosen")
	observeSteerReceipt(turn, "failed", "r1", "late")
	observeSteerReceipt(turn, "failed", "r1", "late")
	observeSteerReceipt(turn, "pending", "", "chosen")
	observeSteerReceipt(turn, "accepted", "r2", "fresh")
	turn.Observe("response.completed", nil)
	observeSteerReceipt(turn, "failed", "r1", "fresh")
	if len(turn.submitted) != 1 || len(turn.accepted) != 1 {
		t.Fatal("duplicate or wrong-parent receipt retired a different steer")
	}
	observeSteerReceipt(turn, "accepted", "r1", "last")
	next = turn.Observe("response.created", []byte(`{"response":{"id":"r3"}}`))
	if next.CorrelationIDs.ClientRequestID != "fresh" || next.SteerReasoning.Update != 6 || turn.Observe("response.completed", nil).Continue {
		t.Fatalf("wrong successor after late duplicates: %+v", next)
	}
}

func TestSteerInvalidReceiptsLeaveSubmissionIntact(t *testing.T) {
	for _, kind := range []string{"accepted", "pending", "failed"} {
		t.Run(kind, func(t *testing.T) {
			turn := turnWithLateSibling(t)
			submitUsageSteer(t, turn, "r2", "fresh")
			turn.Observe("response.incomplete", nil)
			for _, bad := range []string{
				`{"steer":{"id":"bad","previous_response_id":"r1"}`,
				`{"steer":{"id":"bad","previous_response_id":"r2"}`,
				`{"steer":{"previous_response_id":"r2"}}`,
				`{"steer":{"id":7,"previous_response_id":"r2"}}`,
				`{"steer":{"id":" ","previous_response_id":"r2"}}`,
				`{"steer":{"id":"bad","previous_response_id":null}}`,
				`{"steer":{"id":"bad","previous_response_id":42}}`,
				`{"steer":{"id":"bad","previous_response_id":"other"}}`,
			} {
				if p := turn.Observe("response.steer."+kind, []byte(bad)); !p.Control || p.Finished || len(turn.submitted) != 2 || len(turn.accepted) != 0 {
					t.Fatalf("invalid receipt changed the queue: %s, %+v", bad, p)
				}
			}
			if observeSteerReceipt(turn, "failed", "r1", "s2").Finished || !observeSteerReceipt(turn, "failed", "r2", "s3").Finished {
				t.Fatal("valid rejections did not settle exactly once")
			}
		})
	}
}

func TestSteerLateAcceptanceSurvivesUnrelatedLifecycleFrames(t *testing.T) {
	turn := newSteerUsageTurn(t)
	submitUsageSteer(t, turn, "r1", "chosen")
	const terminal = `{"response":{"id":"r1"}}`
	turn.Observe("response.completed", []byte(terminal))
	turn.Observe("response.done", []byte(terminal))
	observeSteerReceipt(turn, "accepted", "r1", "s1")
	for _, bad := range []string{
		terminal,
		`{"response":{"id":"r2"}`,
		`{"response":{"id":"r2","previous_response_id":"other"}}`,
		`{"response":{"id":"r2","previous_response_id":1}}`,
	} {
		if p := turn.Observe("response.created", []byte(bad)); p.Successor || turn.AcceptedSteerParent() != "" {
			t.Fatalf("unrelated creation consumed the control: %s, %+v", bad, p)
		}
	}
	p := turn.Observe("response.created", []byte(`{"response":{"id":"r2"}}`))
	if !p.Successor || p.SteerReasoning.Update != 1 || turn.AcceptedSteerParent() != "r1" {
		t.Fatalf("lost late acceptance: %+v", p)
	}
	turn.Observe("response.completed", []byte(terminal))
	submitUsageSteer(t, turn, "r2", "live")
}

func TestSteerBoundedQueueAndParentlessReceipts(t *testing.T) {
	turn := turnWithLateSibling(t)
	if len(turn.submitted) != 1 || turn.submitted[0] != (steerUsage{parent: "r1"}) {
		t.Fatal("old sibling retained usage data")
	}
	for range 15 {
		submitUsageSteer(t, turn, "r2", "fresh")
	}
	observeSteerReceipt(turn, "accepted", "r2", "fresh")
	if err := turn.Submit([]byte(`{"type":"response.steer","previous_response_id":"r2"}`), func(WebsocketBinding, bool) error {
		t.Fatal("admitted more than 16 outstanding controls")
		return nil
	}); err == nil {
		t.Fatal("queue limit ignored an accepted or outstanding control")
	}
	// A parentless receipt follows wire order. It must not put r2 on hold.
	observeSteerReceipt(turn, "pending", "", "old")
	if _, waiting := turn.Binding(); waiting != "" {
		t.Fatal("late pending control blocked the wrong parent")
	}
	for i := range 64 {
		submitUsageSteer(t, turn, "r2", "more")
		observeSteerReceipt(turn, "failed", "", fmt.Sprint(i))
	}
	if len(turn.retired) > 32 || len(turn.submitted) != 14 || len(turn.accepted) != 1 {
		t.Fatalf("retired=%d submitted=%d accepted=%d", len(turn.retired), len(turn.submitted), len(turn.accepted))
	}
	turn.Observe("response.incomplete", nil)
	p := turn.Observe("response.created", []byte(`{"response":{"id":"r3"}}`))
	if p.CorrelationIDs.ClientRequestID != "fresh" || p.SteerReasoning.Update != 3 {
		t.Fatalf("lost surviving acceptance: %+v", p)
	}
	turn.Detach()
	if turn.submitted != nil || turn.accepted != nil || turn.retired != nil {
		t.Fatal("detach retained control state")
	}
}

func TestSteerDuplicateTerminalNeedsSettledID(t *testing.T) {
	const first = `{"response":{"id":"r1","status":"completed"}}`
	turn := newSteerUsageTurn(t)
	submitUsageSteer(t, turn, "r1", "one")
	if p, action := turn.ObserveFrame("response.completed", []byte(first)); action != WebsocketForward || !p.Continue {
		t.Fatalf("first terminal action=%v progress=%+v", action, p)
	}
	if _, action := turn.ObserveFrame("response.done", []byte(first)); action != WebsocketDuplicateTerminal {
		t.Fatal("replayed parent was not recognized before creation")
	}
	turn.Observe("response.created", []byte(`{"response":{"id":"r2"}}`))
	for _, tc := range []struct{ kind, body string }{
		{"response.completed", `{"response":{"id":"unknown"}}`},
		{"response.completed", `{"response":{"id":"r1"}`},
		{"error", first},
		{"response.output_text.delta", first},
	} {
		if _, action := turn.ObserveFrame(tc.kind, []byte(tc.body)); action != WebsocketForward {
			t.Fatalf("filtered an unproven duplicate %s %s", tc.kind, tc.body)
		}
	}
	submitUsageSteer(t, turn, "r2", "two")
	turn.Observe("response.incomplete", []byte(`{"response":{"id":"r2"}}`))
	turn.Observe("response.created", []byte(`{"response":{"id":"r3"}}`))
	if _, action := turn.ObserveFrame("response.completed", []byte(first)); action != WebsocketDuplicateTerminal {
		t.Fatal("older terminal crossed two successors")
	}
	if _, action := turn.ObserveFrame("response.completed", []byte(`{"response":{"id":"r3"}}`)); action != WebsocketForward {
		t.Fatal("filtered current terminal")
	}
	turn.Detach()
	turn.Bind(WebsocketBinding{}, nil)
	turn.Observe("response.created", []byte(first))
	if _, action := turn.ObserveFrame("response.completed", []byte(first)); action != WebsocketForward {
		t.Fatal("previous binding filtered a new request")
	}
}

func TestSteerLateConfirmationIsScopedToActiveSuccessor(t *testing.T) {
	const late = `{"steer":{"id":"a","previous_response_id":"r1"}}`
	for _, mode := range []string{"fresh first", "late first", "missing parent", "already ended", "ambiguous"} {
		t.Run(mode, func(t *testing.T) {
			turn := newSteerUsageTurn(t)
			submitUsageSteer(t, turn, "r1", "one")
			if mode == "ambiguous" {
				submitUsageSteer(t, turn, "r1", "other")
			}
			turn.Observe("response.completed", []byte(`{"response":{"id":"r1"}}`))
			created := turn.Observe("response.created", []byte(`{"response":{"id":"r2","previous_response_id":"r1"}}`))
			if !created.Successor || turn.SteerDiagnostics() != nil {
				t.Fatal("creation treated as confirmation")
			}
			if mode == "ambiguous" {
				if created.CorrelationIDs != (CorrelationIDs{}) || created.SteerTier != nil {
					t.Fatal("guessed a submission for an ambiguous successor")
				}
				turn.Observe("response.steer.accepted", []byte(late))
				if turn.AcceptedSteerParent() != "" || turn.Observe("response.completed", nil).Continue {
					t.Fatal("ambiguous receipt was promoted or held a slot")
				}
				return
			}
			submitUsageSteer(t, turn, "r2", "two")
			if mode == "already ended" {
				turn.Observe("response.completed", []byte(`{"response":{"id":"r2"}}`))
			}
			if mode == "fresh first" {
				observeSteerReceipt(turn, "accepted", "r2", "b")
			}
			body := late
			if mode == "missing parent" {
				body = `{"steer":{"id":"a"}}`
			}
			p, action := turn.ObserveFrame("response.steer.accepted", []byte(body))
			if mode == "already ended" || mode == "missing parent" {
				if action != WebsocketForward || turn.SteerDiagnostics() != nil || len(turn.submitted) != 1 {
					t.Fatal("unmatched acknowledgement claimed a generation")
				}
			} else if action != WebsocketLateSteerAccepted || !p.Control || p.Successor || p.SteerReasoning.Update != 1 || turn.AcceptedSteerParent() != "r1" || turn.SteerDiagnostics().Snapshot().Attempts != 1 {
				t.Fatalf("lost active confirmation: action=%v progress=%+v", action, p)
			}
			if _, action = turn.ObserveFrame("response.steer.accepted", []byte(body)); action != WebsocketForward {
				t.Fatal("confirmed the same successor twice")
			}
			if mode != "fresh first" {
				observeSteerReceipt(turn, "accepted", "r2", "b")
			}
			if mode != "already ended" {
				turn.Observe("response.completed", []byte(`{"response":{"id":"r2"}}`))
			}
			next := turn.Observe("response.created", []byte(`{"response":{"id":"r3"}}`))
			if next.CorrelationIDs.ClientRequestID != "two" || next.SteerReasoning.Update != 2 || turn.AcceptedSteerParent() != "r2" || turn.Observe("response.completed", nil).Continue {
				t.Fatalf("fresh steer was displaced: %+v", next)
			}
		})
	}
}
