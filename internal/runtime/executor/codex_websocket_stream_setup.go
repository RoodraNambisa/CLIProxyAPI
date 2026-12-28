package executor

import (
	"context"
	"net/http"

	"github.com/gorilla/websocket"
	codexauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/requestcapture"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

type codexWSControls struct {
	prepare    func([]byte) ([]byte, cliproxyexecutor.SteerReasoning, error)
	initial    []byte
	reasoning  cliproxyexecutor.SteerReasoning
	tierSource string
}

func (x *codexWSExchange) prepareSteering(ctx context.Context, preparedIdentity *codexPreparedSessionIdentity, rule *config.CodexServiceTierRule) error {
	if x.turn == nil {
		return nil
	}
	e, auth, baseModel := x.executor, x.auth, x.request.baseModel
	steering, turn, reporter := x.steering, x.turn, x.reporter
	wsHeaders := x.request.headers

	// Control frames share the active turn's negotiated route, including a
	// Lite hint originally supplied only in client_metadata.
	steerHeaders := wsHeaders
	if steering && preparedIdentity.ResponsesLite.Enabled {
		steerHeaders = http.Header{}
		steerHeaders.Set(helps.CodexResponsesLiteHeader, "true")
	}
	var tierSource string
	if steering {
		_, tierSource = cliproxyauth.ResolveServiceTierPolicy(ctx, e.cfg, auth, baseModel)
	}
	prepareSteer := func(control []byte) ([]byte, cliproxyexecutor.SteerReasoning, error) {
		prepared, errPrepare := cliproxyauth.PrepareWebsocketSteer(ctx, auth, e.cfg, func(policy cliproxyauth.CodexImageToolPolicy) ([]byte, error) {
			filtered, errPolicy := filterCodexChatImageTools(control, "", policy)
			if errPolicy != nil {
				return nil, errPolicy
			}
			if codexHostedImageOnLite(auth, filtered, baseModel, steerHeaders, "") {
				if errPolicy = validateCodexLiteImageMode(policy.Mode); errPolicy != nil {
					return nil, errPolicy
				}
			}
			// Ordinary controls keep their existing schema. A control explicitly
			// selecting a tier must respect the bound generation's policy.
			if tierSource != "" && gjson.GetBytes(control, "service_tier").Exists() {
				filtered = helps.ApplyServiceTierPolicy(ctx, e.cfg, auth, baseModel, control, nil, filtered, rule, nil)
			}
			_, baseURL := codexCreds(auth, e.cfg)
			return prepareCodexAudio(ctx, filtered, auth, baseURL)
		})
		if errPrepare != nil {
			return prepared, cliproxyexecutor.SteerReasoning{}, errPrepare
		}
		return prepared, helps.CodexSteerReasoning(prepared), nil
	}
	var initialSteer []byte
	var initialReasoning cliproxyexecutor.SteerReasoning
	if steering && len(turn.InitialSteer) > 0 {
		var err error
		initialSteer, initialReasoning, err = prepareSteer(turn.InitialSteer)
		if err != nil {
			return err

		}
		// The routing envelope is synthetic. Wait for explicit acceptance.
		reporter.SetCodexSteer(cliproxyexecutor.SteerReasoning{})
		if tierSource != "" && gjson.GetBytes(turn.InitialSteer, "service_tier").Exists() {
			reporter.SetSteerServiceTier(tierSource, &cliproxyexecutor.SteerServiceTier{Client: usage.PayloadServiceTier(turn.InitialSteer), Effective: usage.PayloadServiceTier(initialSteer)})
		}
	}

	x.controls = codexWSControls{prepare: prepareSteer, initial: initialSteer, reasoning: initialReasoning, tierSource: tierSource}
	return nil
}

func (s *codexWSStream) bindControls(ctx context.Context) {
	x := s.codexWSExchange
	if x.turn == nil || x.session == nil {
		return
	}
	// Capture only the connection needed by the writer. The reader owns the
	// mutable per-response state and can change reporters after a steer.
	sess, conn, auth, readCh := x.session, x.conn, x.auth, x.readCh
	x.turn.BindWithSteerUsage(cliproxyexecutor.WebsocketBinding{AuthID: auth.ID, InstanceID: auth.RuntimeInstanceID(), Model: x.request.baseModel}, x.controls.prepare, func(control []byte) error {

		if errCurrent := codexWebsocketExecutionStateError(ctx, auth); errCurrent != nil {
			return errCurrent
		}
		if active, _ := sess.activeForConn(conn); active != readCh {
			return cliproxyexecutor.ErrNoActiveResponse
		}
		stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
		defer stop()
		extendCodexWebsocketReadDeadline(conn)
		// Controls are separate writes on the live connection. Their
		// asynchronous events remain part of this turn's incoming stream.
		controlSend := requestcapture.OpenControl(ctx, control)
		errWrite := sess.writeMessage(conn, websocket.TextMessage, control)
		if controlSend != nil {
			if errWrite == nil {
				controlSend.Response(http.StatusSwitchingProtocols, nil)
			}
			controlSend.Finish(errWrite)
		}
		return errWrite

	}, x.controls.reasoning)
	x.controls.prepare = nil
	if x.steering {
		helps.ReleaseRequestBodyAfterStreamEstablished(ctx, x.opts)
		s.out <- cliproxyexecutor.BootstrapCommitStreamChunk()
	}
}

func (x *codexWSExchange) bootstrapGate() *helps.CodexBootstrapDisconnectGate {
	if x.session == nil || (!x.bufferBootstrap && (x.opts.ResponseGuard == nil || !x.opts.ResponseGuard.Config.Enabled)) {
		return nil
	}
	gate := helps.NewCodexBootstrapDisconnectGate(x.session.notifyUpstreamDisconnect)
	x.session.connMu.Lock()
	x.session.bootstrapDisconnectGate = gate
	x.session.connMu.Unlock()
	return gate
}

func (x *codexWSExchange) finishBootstrap(gate *helps.CodexBootstrapDisconnectGate) {
	x.session.connMu.Lock()
	if x.session.bootstrapDisconnectGate == gate {
		x.session.bootstrapDisconnectGate = nil
	}
	x.session.connMu.Unlock()
	gate.Finish(false)
}

// Inspect only the bounded prefix needed by overload recovery and the
// response guard. Deliver every accepted frame through the normal reader.
func (s *codexWSStream) bootstrap(ctx context.Context, gate *helps.CodexBootstrapDisconnectGate) error {
	enabled := s.bufferBootstrap && !cliproxyexecutor.RequiredUpstreamWebsocket(ctx)
	if s.steering || (!s.guard.Enforces() && (!enabled || !helps.RequestBodyReplayable(ctx, s.opts))) {
		return nil
	}
	var probe helps.CodexBootstrapProbe
	if enabled {
		probe = helps.NewCodexBootstrapProbe(s.bootstrapTimeout)
	}
	buffered := 0
	for s.guard.Enforces() || helps.RequestBodyReplayable(ctx, s.opts) {
		msgType, payload, err := readCodexWebsocketFrame(ctx, s.session, s.conn, s.readCh, s.captured)
		if msgType == websocket.TextMessage && len(payload) != 0 {
			s.observeUpstream(ctx, payload)
			helps.ObserveResponsesTokenEvent(s.current, payload)
		}
		if current := codexWebsocketExecutionStateError(ctx, s.auth); current != nil {
			err = current
		}
		s.frames = append(s.frames, codexWebsocketRead{msgType: msgType, payload: payload, err: err})
		buffered += len(payload)
		if err != nil || msgType != websocket.TextMessage {
			break
		}
		hold, status := probe.Observe(payload)
		if status != 0 && enabled && helps.RequestBodyReplayable(ctx, s.opts) {
			err = s.bootstrapFailure(ctx, payload, status)
			s.discardBootstrap(gate, "bootstrap_overload", err)
			return err
		}
		boundary := !hold || buffered >= helps.CodexBootstrapMaxBytes
		if err = s.guard.Observe(payload, boundary); err != nil {
			s.discardBootstrap(gate, "response_guard", err)
			return err
		}
		if probe.TimedOut() {
			s.out <- cliproxyexecutor.BootstrapCommitStreamChunk()
		}
		if boundary || !helps.RequestBodyReplayable(ctx, s.opts) {
			break
		}
	}
	return nil
}

func (s *codexWSStream) bootstrapFailure(ctx context.Context, payload []byte, status int) error {
	captureCodexWebsocketFailure(s.captured)
	_ = s.guard.Observe(payload, false)
	for _, frame := range s.frames {
		s.current.ObserveCodexResponse(frame.payload, "")
	}
	upstream := codexauth.SanitizeAgentIdentityErrorBody(authMetadata(s.auth), payload)
	helps.AppendAPIWebsocketResponse(ctx, s.executor.cfg, s.request.video.SanitizeError(upstream))
	client := applyCodexIdentityExposeResponsePayload(upstream, s.request.identity)
	failure := newCodexBootstrapStatusErr(status, client, parseCodexWebsocketErrorHeaders(payload))
	helps.SanitizeCodexVideoFailure(s.request.video, &failure.msg, &failure.responseBody)
	return failure
}

func (s *codexWSStream) discardBootstrap(gate *helps.CodexBootstrapDisconnectGate, reason string, err error) {
	if gate != nil {
		gate.Finish(true)
	}
	if s.session != nil {
		// A retry must not close the downstream connection.
		s.executor.invalidateUpstreamConnWithoutDisconnectNotify(s.session, s.conn, reason, err)
	}
}
