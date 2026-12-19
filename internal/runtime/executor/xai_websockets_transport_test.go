package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	core "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func xaiTransportContext(t *testing.T, previousAuth string, incremental bool) (context.Context, *core.WebsocketTurn, *core.RequestExecutionDiagnostics) {
	t.Helper()
	d := &core.RequestExecutionDiagnostics{}
	ctx := core.WithDownstreamWebsocket(core.WithRequestExecutionDiagnostics(t.Context(), d))
	turn := &core.WebsocketTurn{PreviousAuthID: previousAuth, Transfer: "full"}
	if incremental {
		ctx = core.WithRequiredUpstreamWebsocket(ctx)
		turn.Transfer = "incremental"
	}
	return core.WithWebsocketTurn(ctx, turn), turn, d
}

func checkXAIReplayRequired(t *testing.T, err error) {
	t.Helper()
	var replay *core.UpstreamWebsocketReplayRequiredError
	if !errors.As(err, &replay) || replay.RetryOtherAuth() || !replay.SkipAuthResult() ||
		!strings.Contains(err.Error(), "previous_response_not_found") || !strings.Contains(err.Error(), "resend the full conversation") {
		t.Fatalf("expected a client replay request, got %v", err)
	}
}

func TestXAIWebsocketTransportBindsPreviousResponseToConnection(t *testing.T) {
	var dials, frames atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dials.Add(1)
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			_, body, errRead := conn.ReadMessage()
			if errRead != nil {
				return
			}
			count := frames.Add(1)
			want := ""
			if count == 2 {
				want = "resp_1"
			}
			if got := gjson.GetBytes(body, "previous_response_id").String(); got != want {
				t.Errorf("frame %d previous ID = %q, want %q", count, got, want)
			}
			reply := strings.Replace(xaiCompletedEvent, "resp_1", fmt.Sprintf("resp_%d", count), 1)
			if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(reply)); errWrite != nil {
				t.Error(errWrite)
				return
			}
		}
	}))
	defer server.Close()
	exec := isolatedXAIWebsocketExecutor(t)
	const session = "transport"
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: true, Metadata: map[string]any{core.ExecutionSessionMetadataKey: session}}
	newAuth := func(id, binding string) *auth.Auth {
		return &auth.Auth{ID: id, Provider: "xai", RuntimeProxyBindingID: binding, RuntimeProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
	}
	a, b := newAuth("a", "one"), newAuth("b", "one")
	rebound := newAuth("a", "two")
	request := func(previous string) core.Request {
		req := xaiStreamRequest()
		if previous != "" {
			req.Payload, _ = sjson.SetBytes(req.Payload, "previous_response_id", previous)
		}
		return req
	}
	send := func(credential *auth.Auth, prior, previous, connection, recovery string) {
		t.Helper()
		ctx, turn, d := xaiTransportContext(t, prior, previous != "")
		if prior != "" && prior != credential.ID {
			core.ObserveWSTransport(ctx, "websocket", "", turn.Transfer, "", "switched")
		}
		result, err := exec.ExecuteStream(ctx, credential, request(previous), opts)
		if err != nil {
			t.Fatal(err)
		}
		drainXAIStream(t, result)
		got := d.Snapshot().WSTransportInfo
		if got.ClientTransport != core.WSTransportWebSocket || got.UpstreamTransport != core.WSTransportWebSocket ||
			got.WSConnection.String() != connection || got.WSRecovery.String() != recovery || turn.ConnectionChanged() != (connection == "new") {
			t.Fatalf("transport = %+v, changed = %t, want %s/%s", got, turn.ConnectionChanged(), connection, recovery)
		}
	}
	reject := func(credential *auth.Auth, prior, previous string) {
		t.Helper()
		beforeDials, beforeFrames := dials.Load(), frames.Load()
		ctx, turn, d := xaiTransportContext(t, prior, true)
		_, err := exec.ExecuteStream(ctx, credential, request(previous), opts)
		checkXAIReplayRequired(t, err)
		if dials.Load() != beforeDials || frames.Load() != beforeFrames || turn.ConnectionChanged() || d.Snapshot().WSConnection != core.WSConnectionUnset {
			t.Fatal("rejected reference dialed, sent or reported a connection")
		}
	}

	reject(a, "a", "missing")
	send(a, "", "", "new", "")
	reject(b, "a", "resp_1")
	reject(b, "", "resp_1")
	reject(rebound, "a", "resp_1")
	reject(a, "a", "unknown")
	// The original connection remains usable after a rejected attempt.
	send(a, "a", "resp_1", "reused", "")
	send(rebound, "a", "", "new", "reconnected")
	reject(rebound, "a", "resp_1")
	reject(rebound, "a", "resp_2")
	_, err := exec.ExecuteStream(core.WithDownstreamWebsocket(t.Context()), b, request("resp_3"), opts)
	checkXAIReplayRequired(t, err)
	send(b, "a", "", "new", "switched")
	reject(b, "b", "resp_3")
	_, err = exec.ExecuteStream(core.WithDownstreamWebsocket(t.Context()), b, request("resp_3"), opts)
	checkXAIReplayRequired(t, err)
	sess := exec.getOrCreateSession(session)
	sess.connMu.Lock()
	conn := sess.conn
	sess.connMu.Unlock()
	exec.invalidateUpstreamConnWithoutDisconnectNotify(sess, conn, "test_disconnect", io.EOF)
	reject(b, "b", "resp_4")
	send(b, "b", "", "new", "reconnected")
	if dials.Load() != 4 || frames.Load() != 5 {
		t.Fatalf("dials = %d, frames = %d", dials.Load(), frames.Load())
	}
}

func TestXAIWebsocketTransportWriteFailure(t *testing.T) {
	for _, incremental := range []bool{true, false} {
		t.Run(fmt.Sprintf("incremental=%t", incremental), func(t *testing.T) {
			var dials atomic.Int32
			release := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				dials.Add(1)
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer func() { _ = conn.Close() }()
				if _, _, errRead := conn.ReadMessage(); errRead != nil {
					t.Error(errRead)
					return
				}
				if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(xaiCompletedEvent)); errWrite != nil {
					t.Error(errWrite)
					return
				}
				// Keep the server from acknowledging the close until the next write.
				<-release
			}))
			defer server.Close()
			defer close(release)
			exec := isolatedXAIWebsocketExecutor(t)
			credential := &auth.Auth{ID: "a", Provider: "xai", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
			opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: true, Metadata: map[string]any{core.ExecutionSessionMetadataKey: "write"}}
			ctx, _, _ := xaiTransportContext(t, "", false)
			req := xaiStreamRequest()
			result, err := exec.ExecuteStream(ctx, credential, req, opts)
			if err != nil {
				t.Fatal(err)
			}
			drainXAIStream(t, result)
			sess := exec.getOrCreateSession("write")
			sess.connMu.Lock()
			conn := sess.conn
			sess.connMu.Unlock()
			if errClose := conn.WriteControl(websocket.CloseMessage, nil, time.Time{}); errClose != nil {
				t.Fatal(errClose)
			}
			ctx, turn, d := xaiTransportContext(t, "a", incremental)
			if incremental {
				req.Payload, _ = sjson.SetBytes(req.Payload, "previous_response_id", "resp_1")
			}
			result, err = exec.ExecuteStream(ctx, credential, req, opts)
			if incremental {
				checkXAIReplayRequired(t, err)
				if dials.Load() != 1 || turn.ConnectionChanged() || d.Snapshot().WSTransportInfo != (core.WSTransportInfo{}) {
					t.Fatal("failed continuation was retried or recorded as sent")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			drainXAIStream(t, result)
			if info := d.Snapshot().WSTransportInfo; dials.Load() != 2 || !turn.ConnectionChanged() || info.WSConnection != core.WSConnectionNew || info.WSRecovery != core.WSRecoveryReconnected {
				t.Fatalf("replacement transport = %+v, dials = %d", info, dials.Load())
			}
		})
	}
}

func TestXAIWebsocketHTTPTransportAndRejectedContinuation(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/responses/compact" {
			_, _ = io.WriteString(w, `{"id":"resp_compact","output":[{"type":"compaction","encrypted_content":"opaque"}]}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: "+xaiCompletedEvent+"\n\n")
	}))
	defer server.Close()
	exec := NewXAIAutoExecutor(&config.Config{})
	exec.wsExec = isolatedXAIWebsocketExecutor(t)
	opts := core.Options{SourceFormat: translator.FormatOpenAIResponse, Stream: true, Metadata: map[string]any{core.ExecutionSessionMetadataKey: "http"}}
	for _, compact := range []bool{false, true} {
		credential := &auth.Auth{ID: "a", Provider: "xai", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "fixture"}}
		req := xaiStreamRequest()
		if compact {
			credential.Attributes["websockets"] = "true"
			req.Payload = []byte(`{"model":"grok-4.3","input":[{"role":"user","content":"hello"},{"type":"compaction_trigger"}]}`)
		}
		ctx, _, d := xaiTransportContext(t, "", false)
		result, err := exec.ExecuteStream(ctx, credential, req, opts)
		if err != nil {
			t.Fatal(err)
		}
		drainXAIStream(t, result)
		if info := d.Snapshot().WSTransportInfo; info.ClientTransport != core.WSTransportWebSocket || info.UpstreamTransport != core.WSTransportHTTP || info.WSConnection != core.WSConnectionUnset {
			t.Fatalf("HTTP observation = %+v", info)
		}
		req.Payload, _ = sjson.SetBytes(req.Payload, "previous_response_id", "old")
		ctx, _, _ = xaiTransportContext(t, "a", true)
		_, err = exec.ExecuteStream(ctx, credential, req, opts)
		checkXAIReplayRequired(t, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("unexpected HTTP request count = %d", calls.Load())
	}
}
