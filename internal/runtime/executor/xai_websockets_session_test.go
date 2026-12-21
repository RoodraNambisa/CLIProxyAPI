package executor

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

func isolatedXAIWebsocketExecutor(t *testing.T) *XAIWebsocketsExecutor {
	t.Helper()
	exec := NewXAIWebsocketsExecutor(&config.Config{})
	exec.store = &codexWebsocketSessionStore{}
	exec.idStore = &xaiWebsocketIDStateStore{}
	t.Cleanup(func() { exec.CloseExecutionSession(cliproxyauth.CloseAllExecutionSessionsID) })
	return exec
}

func checkXAIWebsocketIDStore(t *testing.T, store *xaiWebsocketIDStateStore, total, idle int) map[string]*xaiWebsocketIDState {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.sessions) != total || store.idle.Len() != idle || (store.timer != nil) != (idle > 0) {
		t.Fatalf("IDs = %d, idle = %d, timer = %t, want %d, %d, %t", len(store.sessions), store.idle.Len(), store.timer != nil, total, idle, idle > 0)
	}
	return maps.Clone(store.sessions)
}

func TestXAIWebsocketIDStateIdleExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := &xaiWebsocketIDStateStore{}
		active := store.acquire("in-flight", true)
		active.mapDownstreamToUpstream("client", "upstream")
		first := getXAIWebsocketIDState(store, "first")
		time.Sleep(time.Hour)
		getXAIWebsocketIDState(store, "second")
		time.Sleep(22 * time.Hour)
		if getXAIWebsocketIDState(store, "first") != first {
			t.Fatal("entry expired before the idle TTL")
		}
		time.Sleep(2 * time.Hour)
		synctest.Wait()
		states := checkXAIWebsocketIDStore(t, store, 2, 1)
		if states["second"] != nil || states["first"] != first || states["in-flight"] != active {
			t.Fatal("expiry did not respect last use and in-flight protection")
		}
		store.release(active)
		time.Sleep(24*time.Hour - time.Second)
		synctest.Wait()
		states = checkXAIWebsocketIDStore(t, store, 1, 1)
		if states["in-flight"] != active || active.upstreamIDForDownstream("client") != "upstream" {
			t.Fatal("long stream lost its mapping before 24 idle hours")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		checkXAIWebsocketIDStore(t, store, 0, 0)
	})
}

func TestXAIWebsocketIDStateLastReleaseAndReplacement(t *testing.T) {
	exec := isolatedXAIWebsocketExecutor(t)
	ids := exec.idStore
	first := ids.acquire("shared", false)
	second := ids.acquire("shared", false)
	if first != second {
		t.Fatal("overlapping turns did not share the current ID state")
	}
	ids.release(first)
	checkXAIWebsocketIDStore(t, ids, 1, 0)
	ids.release(second)
	checkXAIWebsocketIDStore(t, ids, 0, 0)

	old := ids.acquire("reused", true)
	exec.CloseExecutionSession("reused")
	replacement := getXAIWebsocketIDState(ids, "reused")
	ids.release(old)
	if checkXAIWebsocketIDStore(t, ids, 1, 1)["reused"] != replacement || old == replacement {
		t.Fatal("late release affected replacement session")
	}
}

func TestXAIWebsocketQueuedMetadataTurnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec := isolatedXAIWebsocketExecutor(t)
		req := xaiStreamRequest()
		req.Metadata = map[string]any{cliproxyexecutor.ExecutionSessionMetadataKey: []byte("metadata")}
		_, first, release, err := exec.acquireWebsocketTurn(t.Context(), "", req, nil, "")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, _, end, errAcquire := exec.acquireWebsocketTurn(ctx, "", req, nil, "")
			if end != nil {
				end()
			}
			done <- errAcquire
		}()
		synctest.Wait()
		cancel()
		if errWait := <-done; !errors.Is(errWait, context.Canceled) {
			t.Fatalf("queued request error = %v", errWait)
		}
		if checkXAIWebsocketIDStore(t, exec.idStore, 1, 0)["metadata"] != first {
			t.Fatal("waiting turn evicted the running turn")
		}
		release()
		checkXAIWebsocketIDStore(t, exec.idStore, 1, 1)
	})
}

func TestXAIWebsocketAuthCloseUnlinksIdleState(t *testing.T) {
	exec := isolatedXAIWebsocketExecutor(t)
	sess := exec.getOrCreateSession("active")
	sess.authID, sess.authInstanceID = "provider", "old"
	getXAIWebsocketIDState(exec.idStore, sess.sessionID)
	exec.CloseAuthInstanceExecutionSessions("provider", "new", "auth_replaced")
	checkXAIWebsocketIDStore(t, exec.idStore, 1, 1)
	exec.CloseAuthInstanceExecutionSessions("provider", "old", "auth_replaced")
	checkXAIWebsocketIDStore(t, exec.idStore, 0, 0)
}

func TestXAIWebsocketQueuedMetadataTurnCannotCrossClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exec := isolatedXAIWebsocketExecutor(t)
		req := xaiStreamRequest()
		req.Metadata = map[string]any{cliproxyexecutor.ExecutionSessionMetadataKey: "metadata"}
		_, _, release, err := exec.acquireWebsocketTurn(t.Context(), "", req, nil, "")
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, _, end, errAcquire := exec.acquireWebsocketTurn(t.Context(), "", req, nil, "")
			if end != nil {
				end()
			}
			done <- errAcquire
		}()
		synctest.Wait()
		exec.CloseExecutionSession("metadata")
		replacement := getXAIWebsocketIDState(exec.idStore, "metadata")
		release()
		if errWait := <-done; !errors.Is(errWait, errXAIWebsocketSessionTerminated) {
			t.Fatalf("stale request error = %v", errWait)
		}
		if checkXAIWebsocketIDStore(t, exec.idStore, 1, 1)["metadata"] != replacement {
			t.Fatal("old turn changed the replacement session")
		}
	})
}

func TestXAIWebsocketIDStateConcurrentCloseAll(t *testing.T) {
	exec := isolatedXAIWebsocketExecutor(t)
	for range 50 {
		sess := exec.getOrCreateSession("shared")
		getXAIWebsocketIDState(exec.idStore, "metadata-only")
		var wg sync.WaitGroup
		wg.Go(func() {
			state := acquireXAIWebsocketIDStateForSession(exec.store, exec.idStore, sess, false)
			exec.idStore.release(state)
		})
		wg.Go(func() { exec.CloseExecutionSession(cliproxyauth.CloseAllExecutionSessionsID) })
		wg.Wait()
		if !sess.terminated || len(exec.store.sessions) != 0 {
			t.Fatal("bulk close retained a transport")
		}
		checkXAIWebsocketIDStore(t, exec.idStore, 0, 0)
	}
}

func TestXAIWebsocketSharedSessionSurvivesManagerReplacement(t *testing.T) {
	manager := cliproxyauth.NewManager(nil, nil, nil)
	var owner SessionRuntime
	t.Cleanup(owner.Close)
	first := owner.XAI(&config.Config{})
	next := owner.XAI(&config.Config{})
	manager.RegisterExecutor(first)
	id := t.Name()
	t.Cleanup(func() { next.CloseExecutionSession(id) })
	sess := first.wsExec.getOrCreateSession(id)
	state := getXAIWebsocketIDState(first.wsExec.idStore, id)
	manager.RegisterExecutor(next)
	if next.wsExec.getOrCreateSession(id) != sess || getXAIWebsocketIDState(next.wsExec.idStore, id) != state {
		t.Fatal("executor replacement discarded the shared session")
	}
}

func TestXAIWebsocketEphemeralStateRelease(t *testing.T) {
	for _, mode := range []string{"complete", "handshake failure", "cancel", "compact failure"} {
		t.Run(mode, func(t *testing.T) {
			exec := isolatedXAIWebsocketExecutor(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				checkXAIWebsocketIDStoreOnRequest(t, exec.idStore, "ephemeral")
				if mode == "handshake failure" {
					http.Error(w, "forbidden", http.StatusForbidden)
					return
				}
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
				if mode == "cancel" {
					_, _, _ = conn.ReadMessage()
					return
				}
				if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(xaiCompletedEvent)); errWrite != nil {
					t.Error(errWrite)
				}
			}))
			defer server.Close()
			auth := &cliproxyauth.Auth{Provider: "xai", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "test"}}
			req := xaiStreamRequest()
			req.Payload = []byte(`{"model":"grok-4.3","prompt_cache_key":"ephemeral","input":[{"role":"user","content":"hello"}]}`)
			if mode == "compact failure" {
				req.Payload = []byte(`{"model":"grok-4.3","prompt_cache_key":"ephemeral","input":[{"type":"compaction_trigger"}]}`)
			}
			ctx, cancel := context.WithCancel(cliproxyexecutor.WithDownstreamWebsocket(t.Context()))
			defer cancel()
			result, err := exec.executeStream(ctx, auth, req, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse, Stream: true})
			switch mode {
			case "handshake failure", "compact failure":
				if err == nil {
					t.Fatal("expected early failure")
				}
			case "cancel":
				if err != nil {
					t.Fatal(err)
				}
				checkXAIWebsocketIDStore(t, exec.idStore, 1, 0)
				cancel()
				for range result.Chunks {
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
				drainXAIStream(t, result)
			}
			checkXAIWebsocketIDStore(t, exec.idStore, 0, 0)
		})
	}
}

func checkXAIWebsocketIDStoreOnRequest(t *testing.T, store *xaiWebsocketIDStateStore, key string) {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	if state := store.sessions[key]; state == nil || state.inFlight != 1 || state.persistent {
		t.Error("temporary state not held during dial")
	}
}

func TestXAIWebsocketRequestMetadataRetainsCompactionHistory(t *testing.T) {
	exec := isolatedXAIWebsocketExecutor(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/responses/compact" {
			body, err := io.ReadAll(r.Body)
			if err != nil || !strings.Contains(string(body), "first-turn") {
				t.Errorf("previous transcript missing from compact request: %v", err)
			}
			_, _ = io.WriteString(w, `{"id":"resp_compact","output":[{"type":"compaction","encrypted_content":"opaque"}]}`)
			return
		}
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
		}
	}))
	defer server.Close()
	auth := &cliproxyauth.Auth{Provider: "xai", ProxyURL: "direct", Attributes: map[string]string{"base_url": server.URL, "api_key": "test"}}
	ctx := cliproxyexecutor.WithDownstreamWebsocket(t.Context())
	req := xaiStreamRequest()
	req.Metadata = map[string]any{cliproxyexecutor.ExecutionSessionMetadataKey: "metadata"}
	for _, payload := range []string{
		`{"model":"grok-4.3","prompt_cache_key":"different","input":[{"role":"user","content":"first-turn"}]}`,
		`{"model":"grok-4.3","input":[{"type":"compaction_trigger"}]}`,
	} {
		req.Payload = []byte(payload)
		result, err := exec.ExecuteStream(ctx, auth, req, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAIResponse, Stream: true})
		if err != nil {
			t.Fatal(err)
		}
		drainXAIStream(t, result)
		checkXAIWebsocketIDStore(t, exec.idStore, 1, 1)
	}
	exec.CloseExecutionSession("metadata")
	checkXAIWebsocketIDStore(t, exec.idStore, 0, 0)
}
