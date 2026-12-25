package sentinel

import (
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/browserprofile"
)

func TestConversationSentinelObserverVMPreservesCollectorState(t *testing.T) {
	const requirementsToken = "requirements"
	collectorDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{2, 40, "collector-state"},
	})
	snapshotDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{7, 3, 40},
	})
	observer, err := newConversationSentinelObserverVM(
		t.Context(),
		collectorDX,
		snapshotDX,
		requirementsToken,
		ConversationTurnstileEnvironment{Persona: browserprofile.DefaultPersona()},
		zeroReader{},
		func() time.Time { return time.Unix(1_700_000_000, 0) },
	)
	if err != nil {
		t.Fatalf("newConversationSentinelObserverVM() error = %v", err)
	}
	defer observer.Close()
	snapshot, err := observer.Snapshot(t.Context())
	if err != nil {
		t.Fatalf("Snapshot() error = %v", err)
	}
	if snapshot != "Y29sbGVjdG9yLXN0YXRl" {
		t.Fatalf("Snapshot() = %q", snapshot)
	}
}

func TestConversationSentinelObserverVMSupportsCurrentPageState(t *testing.T) {
	const requirementsToken = "requirements"
	values, _, _ := normalizeConversationTurnstileEnvironment(
		ConversationTurnstileEnvironment{Persona: browserprofile.DefaultPersona()},
		time.Unix(1_700_000_000, 0),
	)
	for _, key := range []string{
		"window.__oai_so_uk",
		"window.__oai_so_uin",
		"window.__oai_so_ui",
	} {
		if value, ok := values[key]; !ok || value != 0 {
			t.Fatalf("environment[%q] = %#v, present = %t", key, value, ok)
		}
	}

	collectorDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{2, 40, "collector-state"},
	})
	snapshotDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{2, 41, "__oai_so_uk"},
		[]any{6, 42, 10, 41},
		[]any{2, 43, "__oai_so_uin"},
		[]any{6, 44, 10, 43},
		[]any{2, 45, "__oai_so_ui"},
		[]any{6, 46, 10, 45},
		[]any{2, 47, ""},
		[]any{5, 47, 42},
		[]any{2, 48, "|"},
		[]any{5, 47, 48},
		[]any{5, 47, 44},
		[]any{5, 47, 48},
		[]any{5, 47, 46},
		[]any{7, 3, 47},
	})
	observer, err := newConversationSentinelObserverVM(
		t.Context(),
		collectorDX,
		snapshotDX,
		requirementsToken,
		ConversationTurnstileEnvironment{Persona: browserprofile.DefaultPersona()},
		zeroReader{},
		func() time.Time { return time.Unix(1_700_000_000, 0) },
	)
	if err != nil {
		t.Fatalf("newConversationSentinelObserverVM() error = %v", err)
	}
	defer observer.Close()
	snapshot, err := observer.Snapshot(t.Context())
	if err != nil {
		t.Fatalf("Snapshot() error = %v", err)
	}
	if snapshot != "MHwwfDA=" {
		t.Fatalf("Snapshot() = %q", snapshot)
	}
}

func TestConversationSentinelObserverVMPreservesCollectorOwner(t *testing.T) {
	const (
		requirementsToken = "requirements"
		owner             = "11111111-2222-4333-8444-555555555555"
	)
	collectorDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{2, 40, "Reflect"},
		[]any{6, 41, 10, 40},
		[]any{2, 42, "set"},
		[]any{6, 43, 41, 42},
		[]any{2, 44, "__oai_so_owner"},
		[]any{2, 45, owner},
		[]any{7, 43, 10, 44, 45},
	})
	snapshotDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{2, 46, "__oai_so_owner"},
		[]any{6, 47, 10, 46},
		[]any{7, 3, 47},
	})
	observer, err := newConversationSentinelObserverVM(
		t.Context(),
		collectorDX,
		snapshotDX,
		requirementsToken,
		ConversationTurnstileEnvironment{Persona: browserprofile.DefaultPersona()},
		zeroReader{},
		func() time.Time { return time.Unix(1_700_000_000, 0) },
	)
	if err != nil {
		t.Fatalf("newConversationSentinelObserverVM() error = %v", err)
	}
	defer observer.Close()
	snapshot, err := observer.Snapshot(t.Context())
	if err != nil {
		t.Fatalf("Snapshot() error = %v", err)
	}
	if want := base64.StdEncoding.EncodeToString([]byte(owner)); snapshot != want {
		t.Fatalf("Snapshot() = %q, want %q", snapshot, want)
	}
}

func TestConversationSentinelObserverVMReportsCollectorCompatibility(t *testing.T) {
	const requirementsToken = "requirements"
	unsupportedDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{36, "unsupported"},
	})
	_, err := newConversationSentinelObserverVM(
		t.Context(),
		unsupportedDX,
		unsupportedDX,
		requirementsToken,
		ConversationTurnstileEnvironment{Persona: browserprofile.DefaultPersona()},
		zeroReader{},
		time.Now,
	)
	var compatibility *CompatibilityError
	if !errors.As(err, &compatibility) || compatibility.ProgramKind != ProgramObserverCollect {
		t.Fatalf("collector error = %#v", err)
	}
}

func TestConversationSentinelObserverVMPreservesOptionalCollectorCallback(t *testing.T) {
	const requirementsToken = "requirements"
	collector := []any{
		[]any{2, 40, "__oai_so_hpm"},
		[]any{6, 41, 10, 40},
		[]any{2, 42, false},
		// The collector may compare the optional callback before installing it.
		[]any{20, 41, 42, 2, 43, "unexpected callback"},
		[]any{2, 44, "Reflect"},
		[]any{6, 45, 10, 44},
		[]any{2, 46, "set"},
		[]any{6, 47, 45, 46},
		[]any{30, 48, 49, []any{[]any{2, 49, "callback-result"}}},
		[]any{7, 47, 10, 40, 48},
	}
	snapshot := []any{
		[]any{2, 50, "__oai_so_hpm"},
		[]any{6, 51, 10, 50},
		[]any{17, 52, 51},
		[]any{7, 3, 52},
	}
	observer, err := newConversationSentinelObserverVM(t.Context(),
		encodeConversationTurnstileProgram(t, requirementsToken, collector),
		encodeConversationTurnstileProgram(t, requirementsToken, snapshot),
		requirementsToken, ConversationTurnstileEnvironment{Persona: browserprofile.DefaultPersona()}, zeroReader{}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	for range 2 {
		token, err := observer.Snapshot(t.Context())
		if want := base64.StdEncoding.EncodeToString([]byte("callback-result")); err != nil || token != want {
			t.Fatalf("Snapshot() = %q, %v; want %q", token, err, want)
		}
	}
}

func TestConversationSentinelObserverVMReportsSnapshotCompatibility(t *testing.T) {
	const requirementsToken = "requirements"
	collectorDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{2, 40, "collector-state"},
	})
	snapshotDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{36, "unsupported"},
	})
	observer, err := newConversationSentinelObserverVM(
		t.Context(),
		collectorDX,
		snapshotDX,
		requirementsToken,
		ConversationTurnstileEnvironment{Persona: browserprofile.DefaultPersona()},
		zeroReader{},
		time.Now,
	)
	if err != nil {
		t.Fatalf("newConversationSentinelObserverVM() error = %v", err)
	}
	defer observer.Close()
	_, err = observer.Snapshot(t.Context())
	var compatibility *CompatibilityError
	if !errors.As(err, &compatibility) || compatibility.ProgramKind != ProgramObserverSnapshot {
		t.Fatalf("snapshot error = %#v", err)
	}
}

func TestConversationSentinelObserverVMPreservesMissingValueProvenance(t *testing.T) {
	const requirementsToken = "requirements"
	collectorDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{2, 40, "navigator"},
		[]any{6, 41, 10, 40},
		[]any{2, 42, "futureCapability"},
		[]any{6, 43, 41, 42},
	})
	snapshotDX := encodeConversationTurnstileProgram(t, requirementsToken, []any{
		[]any{7, 3, 43},
	})
	observer, err := newConversationSentinelObserverVM(
		t.Context(),
		collectorDX,
		snapshotDX,
		requirementsToken,
		ConversationTurnstileEnvironment{Persona: browserprofile.DefaultPersona()},
		zeroReader{},
		time.Now,
	)
	if err != nil {
		t.Fatalf("newConversationSentinelObserverVM() error = %v", err)
	}
	defer observer.Close()
	_, err = observer.Snapshot(t.Context())
	var compatibility *CompatibilityError
	if !errors.As(err, &compatibility) || compatibility.ProgramKind != ProgramObserverSnapshot || compatibility.Kind != CompatibilityMissingEnvironment {
		t.Fatalf("snapshot missing-value error = %#v", err)
	}
}
