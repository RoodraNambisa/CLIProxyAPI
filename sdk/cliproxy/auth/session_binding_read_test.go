package auth

import (
	"fmt"
	"strings"
	"testing"
)

func bindingFixture(tb testing.TB, n int) *Manager {
	tb.Helper()
	s := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{})
	tb.Cleanup(s.Stop)
	m := NewManager(nil, s, nil)
	for i := range 16 {
		id := fmt.Sprintf("fixture-%d", i)
		if _, err := m.Register(WithSkipPersist(tb.Context()), &Auth{ID: id, Provider: "test", Index: fmt.Sprintf("account-%d", i)}); err != nil {
			tb.Fatal(err)
		}
	}
	for i := range n {
		s.cache.Set(fmt.Sprintf("test::synthetic-session-%d::model", i), fmt.Sprintf("fixture-%d", i%16))
	}
	return m
}

func TestBindingSnapshotsRespectFilterWithoutExposingCaller(t *testing.T) {
	m := bindingFixture(t, 256)
	rows, ok := m.SessionBindings("")
	if !ok || len(rows) != 256 {
		t.Fatalf("found %d sessions", len(rows))
	}
	idx := rows[0].AuthIndex
	if idx == "" {
		t.Fatal("missing credential index")
	}
	rows, ok = m.SessionBindings(idx)
	if !ok || len(rows) != 16 {
		t.Fatalf("found %d filtered sessions", len(rows))
	}
	for i, v := range rows {
		if v.AuthIndex != idx || v.Provider != "test" || v.Model != "model" || v.Kind != "session" || strings.Contains(v.SessionID, "synthetic-session") || i > 0 && rows[i-1].SessionID >= v.SessionID {
			t.Fatal("lost credential, stable ordering or private caller scope")
		}
	}
	if got := m.UnbindSession("", idx); got != 16 {
		t.Fatalf("removed %d sessions", got)
	}
	if rest, _ := m.SessionBindings(""); len(rest) != 240 {
		t.Fatal("unrelated sessions removed")
	}
}

func TestBindingFilterRechecksReplacedCredential(t *testing.T) {
	m := bindingFixture(t, 16)
	selector := m.selectorForContext().(*SessionAffinitySelector)
	before, _ := m.GetByID("fixture-0")
	if before == nil || before.Index == "" {
		t.Fatal("missing fixture")
	}
	reads := 0
	view := credentialReader{directory: &m.credentials, guard: replaceOnReadUnlock(func() {
		reads++
		if reads == 1 {
			next := before.Clone()
			next.Index = "new-account"
			m.credentials.installLocked(next.ID, next, nil)
		}
	})}
	rows := selector.bindingRows(view, before.Index)
	if reads != 2 || len(rows) != 0 {
		t.Fatalf("stale index attributed %d sessions after %d reads", len(rows), reads)
	}
	if current, _ := m.SessionBindings("new-account"); len(current) != 1 {
		t.Fatalf("expected one current binding, found %d", len(current))
	}
}

func BenchmarkSessionBindingList(b *testing.B) {
	m := bindingFixture(b, 4096)
	rows, _ := m.SessionBindings("")
	if len(rows) != 4096 {
		b.Fatal("missing sessions")
	}
	for _, idx := range []string{"", rows[0].AuthIndex} {
		want, name := 4096, "all"
		if idx != "" {
			want, name = 256, "one"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if got, _ := m.SessionBindings(idx); len(got) != want {
					b.Fatal(len(got))
				}
			}
		})
	}
}
