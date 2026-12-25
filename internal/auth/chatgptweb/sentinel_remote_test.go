package chatgptweb

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	sentinelcore "github.com/router-for-me/CLIProxyAPI/v6/internal/sentinel"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
)

func TestLoginUnavailableComputeNodeDiscardsPendingCopy(t *testing.T) {
	fixture := newLoginFixture(t, http.StatusOK, "")
	var calls atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			calls.Add(1)
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer endpoint.Close()
	pool := sentinelcore.NewComputePool()
	defer pool.Close()
	scopes := []string{"login"}
	if err := pool.UpdateConfig("remote", sentinelconfig.Remote{
		Scopes: &scopes, Nodes: []sentinelconfig.Node{{Name: "fixture", URL: endpoint.URL, APIKey: "fixture"}},
	}, sentinelcore.RuntimeConfig{}); err != nil {
		t.Fatal(err)
	}
	s := newTestWebService(fixture.options(time.Now()))
	current := &Credential{Email: "person@example.com", Password: "fixture", LifecycleState: LifecycleActive}
	got, err := s.Login(sentinelcore.WithComputePool(t.Context(), pool), LoginInput{Credential: current, Relogin: true})
	if calls.Load() == 0 || !IsLoginInfrastructureError(err) || got != nil || current.LifecycleState != LifecycleActive {
		t.Fatalf("calls=%d infrastructure=%v returned=%v state=%q", calls.Load(), IsLoginInfrastructureError(err), got != nil, current.LifecycleState)
	}
}

func TestSentinelComputeAuthFlow(t *testing.T) {
	node, err := sentinelcore.NewComputeServer(sentinelconfig.Server{Enabled: true, APIKeys: []string{"key-a"}})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	endpoint := httptest.NewServer(node)
	defer endpoint.Close()
	pool := sentinelcore.NewComputePool()
	defer pool.Close()
	scopes := []string{"login"}
	if err := pool.UpdateConfig("remote", sentinelconfig.Remote{Scopes: &scopes, Nodes: []sentinelconfig.Node{{Name: "one", URL: endpoint.URL, APIKey: "key-a"}}}, sentinelcore.RuntimeConfig{}); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	official := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Path != "/backend-api/sentinel/req" {
			t.Error("unexpected official request")
		}
		calls.Add(1)
		_, _ = io.WriteString(w, `{"token":"challenge","proofofwork":{"required":true,"seed":"fixture","difficulty":"ffffffff"}}`)
	}))
	defer official.Close()
	client, err := NewClient(DefaultPersona(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	sentinel, err := newTestLoginSession(client, official.URL, official.URL, "test-device", zeroReader{}, time.Now, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := sentinelcore.WithComputePool(t.Context(), pool)
	for _, flow := range []string{"authorize_continue", "password_verify", "email_otp_validate"} {
		token, err := sentinel.Token(ctx, flow)
		if err != nil {
			t.Fatal(err)
		}
		var decoded map[string]string
		if json.Unmarshal([]byte(token), &decoded) != nil || decoded["flow"] != flow || decoded["c"] != "challenge" {
			t.Fatal("auth envelope changed")
		}
	}
	if calls.Load() != 3 {
		t.Fatal("authentication replayed")
	}
}
