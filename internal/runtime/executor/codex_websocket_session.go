package executor

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/proxyregion"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/util"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type codexWebsocketSessionStore struct {
	closed   bool
	mu       sync.Mutex
	sessions map[string]*codexWebsocketSession
}

type codexWebsocketSession struct {
	instructionChain helps.CodexInstructionChain
	timeContextRoute proxyregion.Route
	sessionID        string

	reqMu sync.Mutex

	connMu                 sync.Mutex
	conn                   *websocket.Conn
	wsURL                  string
	authID                 string
	authInstanceID         string
	proxyBindingID         string
	proxyIdentity          string
	softwareIdentity       codexauth.SoftwareIdentity
	identityPolicyDigest   [32]byte
	requestScopeDigest     [sha256.Size]byte
	requestModel           string
	cacheSessionDigest     [sha256.Size]byte
	managedStateModel      string
	managedStateUse        helps.CodexManagedStateUse
	responseGuardHandshake config.CodexResponseEvidence
	managedStateRejected   bool
	xaiHeaderDigest        string
	xaiHandshake           *helps.XAITransmission
	// multiAgentResponse describes only the tools committed on the current conn.
	// It is guarded by connMu and contains no request bodies or connection pointer.
	multiAgentResponse helps.CodexMultiAgentResponsePolicy
	usageTurns         *helps.CodexUsageTurns
	// pendingAuthID and dialGeneration identify an in-flight Codex dial before a
	// connection has been installed on the session.
	pendingAuthID         string
	pendingAuthInstanceID string
	pendingProxyBindingID string
	pendingProxyIdentity  string
	dialGeneration        uint64
	// terminated prevents Codex requests that already captured this session from
	// reconnecting after the session has been removed from its store.
	terminated bool
	// Guarded by connMu. Idle sockets retain only the input loss counter.
	recoverTransport bool
	inputEpoch       helps.CodexWebsocketInput
	reconnectReason  cliproxyexecutor.WSRecoveryReason

	writeMu sync.Mutex

	activeMu     sync.Mutex
	activeCh     chan codexWebsocketRead
	activeConn   *websocket.Conn
	activeDone   <-chan struct{}
	activeCancel context.CancelFunc
	terminalConn *websocket.Conn
	terminalErr  error

	readerConn *websocket.Conn
	// Guarded by connMu; limited to the current request's bootstrap probe.
	bootstrapDisconnectGate *helps.CodexBootstrapDisconnectGate

	upstreamDisconnectOnce sync.Once
	upstreamDisconnectCh   chan error
	upstreamCloseState     helps.WebsocketCloseState
	// logRedactor is protected by connMu.
	logRedactor *util.PromptCacheLogRedactor
}

// Buffer a short burst, then let the upstream reader apply backpressure.
// Keep a separate channel for each attempt so late frames cannot cross turns.
const codexWebsocketReadBuffer = 128

type codexWebsocketRead struct {
	conn    *websocket.Conn
	msgType int
	payload []byte
	err     error
}

func (s *codexWebsocketSession) multiAgentResponseForConn(conn *websocket.Conn) helps.CodexMultiAgentResponsePolicy {
	if s == nil || conn == nil {
		return helps.CodexMultiAgentResponsePolicy{}
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.terminated || s.conn != conn {
		return helps.CodexMultiAgentResponsePolicy{}
	}
	return s.multiAgentResponse
}

func (s *codexWebsocketSession) commitMultiAgentResponseForConn(conn *websocket.Conn, policy helps.CodexMultiAgentResponsePolicy) {
	if s == nil || conn == nil {
		return
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if !s.terminated && s.conn == conn {
		s.multiAgentResponse = policy
	}
}

// reqMu serializes all access to a connection's turn history. The reader
// only detaches the pointer under connMu. Do not parse transcripts while
// holding connMu, which is also needed by the session store during cleanup.
func (s *codexWebsocketSession) usageHistory(conn *websocket.Conn, create bool) *helps.CodexUsageTurns {
	if s == nil {
		return nil
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.terminated || s.conn != conn {
		return nil
	}
	if s.usageTurns == nil && create {
		s.usageTurns = &helps.CodexUsageTurns{}
	}
	return s.usageTurns
}

func (s *codexWebsocketSession) inheritUsageEffort(conn *websocket.Conn, r *helps.UsageReporter, body []byte, steerParent string) {
	if turns := s.usageHistory(conn, false); turns != nil {
		if steerParent != "" {
			turns.InheritFrom(r, steerParent)
		} else {
			turns.Inherit(r, body)
		}
	}
}

func (s *codexWebsocketSession) rememberUsageEffort(conn *websocket.Conn, r *helps.UsageReporter, payload []byte) {
	if turns := s.usageHistory(conn, true); turns != nil {
		turns.Remember(r, payload)
	}
}

func (s *codexWebsocketSession) setActive(ch chan codexWebsocketRead) {
	s.setActiveForConn(ch, nil)
}

func (s *codexWebsocketSession) setActiveForConn(ch chan codexWebsocketRead, conn *websocket.Conn) {
	if s.activateReader(ch, conn) && ch != nil {
		extendCodexWebsocketReadDeadline(conn)
	}
}

// activateReader binds one attempt to a reader without imposing a
// provider-specific idle deadline.
func (s *codexWebsocketSession) activateReader(ch chan codexWebsocketRead, conn *websocket.Conn) bool {
	if s == nil {
		return false
	}
	s.activeMu.Lock()
	// The reader starts at upgrade and can exit before activation. Publish
	// its cause instead of installing a channel that nobody can service.
	if ch != nil && conn != nil && s.terminalConn == conn && s.terminalErr != nil {
		err := s.terminalErr
		s.activeMu.Unlock()
		select {
		case ch <- codexWebsocketRead{conn: conn, err: err}:
		default:
		}
		close(ch)
		return false
	}
	if s.activeCancel != nil {
		s.activeCancel()
		s.activeCancel = nil
		s.activeDone = nil
	}
	s.activeCh = ch
	s.activeConn = conn
	if ch != nil {
		activeCtx, activeCancel := context.WithCancel(context.Background())
		s.activeDone = activeCtx.Done()
		s.activeCancel = activeCancel
	}
	s.activeMu.Unlock()
	return true
}

func (s *codexWebsocketSession) replaceActiveForConn(ch chan codexWebsocketRead, oldConn, newConn *websocket.Conn) chan codexWebsocketRead {
	if s == nil {
		return nil
	}
	s.clearActiveForConn(ch, oldConn)
	next := make(chan codexWebsocketRead, codexWebsocketReadBuffer)
	s.setActiveForConn(next, newConn)
	return next
}

func (s *codexWebsocketSession) clearActive(ch chan codexWebsocketRead) bool {
	return s.clearActiveForConn(ch, nil)
}

func (s *codexWebsocketSession) clearActiveForConn(ch chan codexWebsocketRead, conn *websocket.Conn) bool {
	if s == nil {
		return false
	}
	s.activeMu.Lock()
	cleared := s.activeCh == ch && (conn == nil || s.activeConn == conn)
	if cleared {
		s.activeCh = nil
		s.activeConn = nil
		if s.activeCancel != nil {
			s.activeCancel()
		}
		s.activeCancel = nil
		s.activeDone = nil
	}
	s.activeMu.Unlock()
	return cleared
}

func (s *codexWebsocketSession) activeForConn(conn *websocket.Conn) (chan codexWebsocketRead, <-chan struct{}) {
	if s == nil {
		return nil, nil
	}
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	if s.activeConn != nil && s.activeConn != conn {
		return nil, nil
	}
	return s.activeCh, s.activeDone
}

func (s *codexWebsocketSession) terminalError(conn *websocket.Conn) error {
	s.activeMu.Lock()
	defer s.activeMu.Unlock()
	if s.terminalConn == conn {
		return s.terminalErr
	}
	return nil
}

func (s *codexWebsocketSession) writeMessage(conn *websocket.Conn, msgType int, payload []byte) error {
	if s == nil {
		return fmt.Errorf("codex websockets executor: session is nil")
	}
	if conn == nil {
		return fmt.Errorf("codex websockets executor: websocket conn is nil")
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return conn.WriteMessage(msgType, payload)
}

// Only touch net.Conn deadlines from the writer. Gorilla has a single reader.
func extendCodexWebsocketReadDeadline(conn *websocket.Conn) {
	if conn != nil && conn.UnderlyingConn() != nil {
		_ = conn.UnderlyingConn().SetReadDeadline(time.Now().Add(codexResponsesWebsocketIdleTimeout))
	}
}

func (s *codexWebsocketSession) configureConn(conn *websocket.Conn) {
	if conn == nil {
		return
	}
	if s != nil {
		s.activeMu.Lock()
		s.terminalConn, s.terminalErr = nil, nil
		s.activeMu.Unlock()
		s.upstreamCloseState.Configure(conn)
	}
	configureCodexKeepalive(conn, s)
}

// Standalone connections remain active for their whole lifetime. Pooled
// connections only renew the read deadline during an active turn.
func configureCodexKeepalive(conn *websocket.Conn, s *codexWebsocketSession) {
	renew := func() {
		if ch, _ := s.activeForConn(conn); s == nil || ch != nil {
			extendCodexWebsocketReadDeadline(conn)
		}
	}
	conn.SetPingHandler(func(appData string) error {
		renew()
		// Gorilla permits control writes concurrently with the application writer.
		return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(10*time.Second))
	})
	conn.SetPongHandler(func(string) error { renew(); return nil })
}

func (s *codexWebsocketSession) notifyUpstreamDisconnect(err error) {
	if s == nil {
		return
	}
	s.upstreamDisconnectOnce.Do(func() {
		if s.upstreamDisconnectCh == nil {
			return
		}
		select {
		case s.upstreamDisconnectCh <- err:
		default:
		}
		close(s.upstreamDisconnectCh)
	})
}

func executionSessionIDFromOptions(opts cliproxyexecutor.Options) string {
	if len(opts.Metadata) == 0 {
		return ""
	}
	raw, ok := opts.Metadata[cliproxyexecutor.ExecutionSessionMetadataKey]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []byte:
		return strings.TrimSpace(string(v))
	default:
		return ""
	}
}

func (e *CodexWebsocketsExecutor) getOrCreateSession(sessionID string) *codexWebsocketSession {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil
	}
	if e == nil {
		return nil
	}
	return e.store.session(sessionID)
}

func (store *codexWebsocketSessionStore) session(sessionID string) *codexWebsocketSession {
	if store == nil {
		return nil
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.closed {
		return nil
	}
	if store.sessions == nil {
		store.sessions = make(map[string]*codexWebsocketSession)
	}
	if sess, ok := store.sessions[sessionID]; ok && sess != nil {
		return sess
	}
	sess := &codexWebsocketSession{
		sessionID:            sessionID,
		upstreamDisconnectCh: make(chan error, 1),
	}
	store.sessions[sessionID] = sess
	return sess
}

func (e *CodexWebsocketsExecutor) UpstreamDisconnectChan(sessionID string) <-chan error {
	sess := e.getOrCreateSession(sessionID)
	if sess == nil {
		return nil
	}
	return sess.upstreamDisconnectCh
}
