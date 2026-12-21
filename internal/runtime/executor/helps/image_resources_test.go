package helps

import (
	"errors"
	"testing"
)

func TestIndependentImageResourceReservations(t *testing.T) {
	a, b := NewImageResources(), NewImageResources()
	a.Memory.Resize(16)
	b.Memory.Resize(32)
	first, peer := a.NewLeaseSet(), b.NewLeaseSet()
	defer first.Release()
	defer peer.Release()
	if !first.TryAcquireInputExact(8) || !peer.TryAcquireInputExact(16) {
		t.Fatal("cannot reserve input")
	}
	if !first.TryReserveCompletion(4) || !peer.TryReserveCompletion(8) {
		t.Fatal("cannot reserve finalization space")
	}
	finish, err := first.BeginFinalization(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	if got := b.Memory.Snapshot(); got.ProcessingBytes != 24 || got.CompletionReservations != 1 || got.RevokedCompletionReservations != 0 {
		t.Fatalf("finalization revoked a peer's reservation: %+v", got)
	}
	spool := a.BeginSpool()
	spool.SetBytes(16)
	if a.SpoolSnapshot().CurrentBytes != 16 || b.SpoolSnapshot().CurrentBytes != 0 {
		t.Fatal("spool counters crossed resource scopes")
	}
	spool.FinishCleanup(nil)
	a.Memory.Resize(24)
	lease := a.NewChildLeaseSet(8)
	defer lease.Release()
	if err := lease.AcquireExact(t.Context(), 17); !errors.Is(err, ErrChatGPTWebImageMemoryWorkingSetTooLarge) {
		t.Fatalf("shared input was not included: %v", err)
	}
}

func TestImageResourcesFollowOriginalLeases(t *testing.T) {
	a, b := NewImageResources(), NewImageResources()
	leases := a.NewLeaseSet()
	defer leases.Release()
	ctx := WithChatGPTWebImageMemoryLeaseSet(WithImageResources(t.Context(), b), leases)
	if RequestImageResources(ctx) != a {
		t.Fatal("request lost its original budget")
	}
	release, err := AcquireChatGPTWebImageMemory(ctx, 8)
	if err != nil {
		t.Fatal(err)
	}
	if a.Memory.Snapshot().ProcessingBytes != 8 || b.Memory.Snapshot().ProcessingBytes != 0 {
		t.Fatal("transient memory charged to the wrong controller")
	}
	release()
	if a.Memory.Snapshot().ProcessingBytes != 0 {
		t.Fatal("transient memory leak")
	}
}
