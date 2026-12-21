package management

import (
	"bytes"
	"testing"
)

// Exercise access policy without a router, file store or service.
func TestAccessDecisionOwnership(t *testing.T) {
	a := &managementAccess{envSecret: "demo"}
	b := &managementAccess{envSecret: "demo"}
	if len(a.keyForProof()) == 0 || bytes.Equal(a.keyForProof(), b.keyForProof()) {
		t.Fatal("shared proof state")
	}
	remote := accessAttempt{ip: "test-peer", provided: "demo"}
	if got, _ := a.authorize(accessPolicy{}, remote); got != accessRemoteDisabled {
		t.Fatalf("remote access %d", got)
	}
	policy := accessPolicy{allowRemote: true}
	for range maxFailures {
		if d, _ := a.authorize(policy, accessAttempt{ip: remote.ip}); d != accessKeyMissing {
			t.Fatalf("missing key %d", d)
		}
	}
	if d, left := a.authorize(policy, remote); d != accessBlocked || left <= 0 {
		t.Fatal("missing retry duration")
	}
	if d, _ := b.authorize(policy, remote); d != accessAllowed {
		t.Fatal("peer inherited block")
	}
	a.setLocal("local-only")
	if d, _ := a.authorize(policy, accessAttempt{local: true, provided: "local-only"}); d != accessAllowed {
		t.Fatal("local operator denied")
	}
	if d, _ := a.authorize(policy, accessAttempt{ip: "second", provided: "local-only"}); d != accessDenied {
		t.Fatal("local override escaped")
	}
}
