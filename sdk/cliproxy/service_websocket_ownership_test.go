package cliproxy

import (
	"context"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"testing"
)

type sessionProbe interface {
	UpstreamDisconnectChan(string) <-chan error
	CloseExecutionSession(string)
}

func TestWebsocketSessionsBelongToService(t *testing.T) {
	for _, provider := range []string{"codex", "xai"} {
		t.Run(provider, func(t *testing.T) {
			a := isolatedHookFixture(t, nil)
			b := isolatedHookFixture(t, nil)
			bind := func(s *Service) sessionProbe {
				s.ensureExecutorsForAuthWithMode(&coreauth.Auth{ID: "same", Provider: provider}, true)
				exec, ok := s.coreManager.Executor(provider)
				if !ok {
					t.Fatal("executor was not registered")
				}
				return exec.(sessionProbe)
			}
			id := t.Name()
			first, peer := bind(a), bind(b)
			ch, other := first.UpstreamDisconnectChan(id), peer.UpstreamDisconnectChan(id)
			defer peer.CloseExecutionSession(id)
			if ch == nil || other == nil || ch == other {
				t.Error("two services share one upstream channel")
			}
			next := bind(a)
			if ch != next.UpstreamDisconnectChan(id) {
				t.Fatal("replacement discarded the live session")
			}
			next.CloseExecutionSession(id)
			if peer.UpstreamDisconnectChan(id) != other {
				t.Error("peer lost its connection after explicit close")
			}
			if fresh := next.UpstreamDisconnectChan(id); fresh == nil || fresh == ch {
				t.Error("closed session reused")
			}
			if err := a.Shutdown(context.Background()); err != nil {
				t.Fatal(err)
			}
			if first.UpstreamDisconnectChan(id) != nil || next.UpstreamDisconnectChan(id) != nil {
				t.Error("stopped service reopened sessions")
			}
			if peer.UpstreamDisconnectChan(id) != other {
				t.Error("shutting down a peer changed the session")
			}
		})
	}
}
