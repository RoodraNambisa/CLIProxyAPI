package live

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestProjectIdentityAcrossMediaAndArchive(t *testing.T) {
	h := NewHandler(nil, nil)
	defer h.Close()
	for _, refs := range []*projectReferences{&h.directProjects, &h.archive} {
		key := liveSessionKey("session-owner")
		ref := &projectReference{key: key, owner: callOwner{1}, instance: "fixture"}
		if err := refs.put(ref, time.Hour); err != nil {
			t.Fatal(err)
		}
		for _, slot := range []*callReservation{nil, h.liveSessions.reserve()} {
			if release, ok := h.holdProjectID(key, slot); ok {
				release()
				t.Error("duplicate project session accepted")
			}
			if slot != nil {
				slot.release()
			}
		}
		if ref2 := refs.lookup("session-owner", callOwner{1}); ref2 != ref {
			t.Error("existing reference changed")
		}
		refs.remove(ref)
		release, ok := h.holdProjectID(key, nil)
		if !ok {
			t.Fatal("stale hold prevented reuse")
		}
		release()
	}
}

func TestProjectIdentityConcurrentRegistration(t *testing.T) {
	h := NewHandler(nil, nil)
	defer h.Close()
	var wg, ready sync.WaitGroup
	var winners atomic.Int32
	var start = make(chan struct{})
	ready.Add(16)
	for i := range 16 {
		wg.Go(func() {
			var slot *callReservation
			if i%2 == 0 {
				slot = h.liveSessions.reserve()
				if slot == nil {
					t.Error("missing reservation")
				} else {
					defer slot.release()
				}
			}
			<-start
			release, ok := h.holdProjectID(liveSessionKey("same"), slot)
			ready.Done()
			if ok {
				winners.Add(1)
				ready.Wait()
				release()
			}
		})
	}
	close(start)
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatal("duplicate reservation")
	}
	if len(h.liveSessions.heldIDs) != 0 || h.liveSessions.reserved != 0 {
		t.Fatal("stale reservation")
	}
}
