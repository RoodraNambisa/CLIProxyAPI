package management

import (
	"testing"
	"time"
)

func TestAttemptStateExpiryAndIsolation(t *testing.T) {
	now := time.Unix(1900000000, 0)
	var a managementAccess
	for range maxFailures - 1 {
		a.failure("test-a", now)
	}
	if a.blockedFor("test-a", now) != 0 {
		t.Fatal("blocked too early")
	}
	a.failure("test-a", now)
	if a.blockedFor("test-a", now) != banDuration || a.blockedFor("test-b", now) != 0 {
		t.Fatal("independent clients did not keep independent counters")
	}
	a.failure("test-b", now)
	a.success("test-b")
	if a.blockedFor("test-a", now.Add(banDuration-time.Second)) != time.Second {
		t.Fatal("another client changed the active ban")
	}
	if a.blockedFor("test-a", now.Add(banDuration)) != 0 || a.failed["test-a"].count != 0 {
		t.Fatal("ban was not reset on expiry")
	}
	a.purgeStaleAttempts(now.Add(attemptMaxIdleTime + time.Second))
	if len(a.failed) != 0 {
		t.Fatal("idle attempts were retained")
	}
}

func TestPendingLoginCannotReplaceExistingFlow(t *testing.T) {
	var logins xaiPendingLogins
	first, second := &xaiPKCEPending{}, &xaiPKCEPending{}
	if !logins.add("test", first) || logins.add("test", second) {
		t.Fatal("unexpected registration")
	}
	logins.remove("test", first)
	if !logins.add("test", second) {
		t.Fatal("released slot still occupied")
	}
	logins.remove("test", first)
	if logins.pending["test"] != second {
		t.Fatal("late cleanup removed a newer flow")
	}
}
