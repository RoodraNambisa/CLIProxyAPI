package chatgptweb

import (
	"errors"
	"net/http"
	"testing"
)

type mailboxTransportProbe struct{ closes int }

func (p *mailboxTransportProbe) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("unexpected network request")
}

func (p *mailboxTransportProbe) CloseIdleConnections() { p.closes++ }

func TestMailboxOwnsOnlyPerAttemptClients(t *testing.T) {
	config := newAPI798Mailbox(Options{})
	open := func(m api798Mailbox) *api798MailboxSession {
		t.Helper()
		session, err := m.open(api798TestURL, "person@example.com")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(session.close)
		return session
	}

	first, second := open(config), open(config)
	if config.client != nil || !first.owned || first.mailbox.client == second.mailbox.client ||
		first.mailbox.client.Transport == second.mailbox.client.Transport {
		t.Fatal("default mailbox transport leaked across attempts")
	}
	probe := &mailboxTransportProbe{}
	first.mailbox.client.Transport = probe
	first.close()
	first.close()
	if probe.closes != 1 || !second.owned {
		t.Fatal("failed to release an owned client exactly once")
	}
	shared := &http.Client{Transport: probe}
	borrowed := open(newAPI798Mailbox(Options{API798HTTPClient: shared}))
	if borrowed.mailbox.client != shared || borrowed.owned {
		t.Fatal("lost injected client")
	}
	borrowed.close()
	if probe.closes != 1 {
		t.Fatal("caller-owned client was closed")
	}
}
