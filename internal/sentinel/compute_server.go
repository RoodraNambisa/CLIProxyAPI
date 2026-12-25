package sentinel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelcompat"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/sentinelconfig"
)

// A retained session reserves two VM heaps plus input/result and SDK headroom.
const computeSessionReservation int64 = 128 << 20

// JSON decoding/encoding may retain several copies of the bounded wire payload.
const computeRPCReservation int64 = 3 * sentinelComputeMaxBody

type computeCachedOperation struct {
	hash     [32]byte
	response sentinelComputeResponse
	status   int
}

type computeServerSession struct {
	id         string
	owner      [32]byte
	lock       chan struct{}
	cancel     context.CancelFunc
	active     context.CancelFunc // protected by ComputeServer.mu, at most one operation holds lock
	state      *computeState
	generation *computeGeneration
	lastUsed   time.Time
	lease      time.Duration
	cache      map[string]computeCachedOperation
	phase      int
	closing    bool
}

type ComputeServerSnapshot struct {
	Capabilities  []string              `json:"capabilities"`
	Enabled       bool                  `json:"enabled"`
	Draining      bool                  `json:"draining"`
	Instance      string                `json:"instance"`
	Protocol      int                   `json:"protocol"`
	Active        int                   `json:"active"`
	Queued        int                   `json:"queued"`
	Sessions      int                   `json:"sessions"`
	ReservedBytes int64                 `json:"reserved_bytes"`
	GoSuccess     uint64                `json:"go_success"`
	SDKSuccess    uint64                `json:"sdk_success"`
	Failures      uint64                `json:"failures"`
	RulesHash     string                `json:"rules_hash"`
	Limits        sentinelconfig.Limits `json:"limits"`
	SDK           RuntimeSnapshot       `json:"sdk"`
}

// ComputeServer is an isolated, credential-free, local-only RPC handler.
type ComputeServer struct {
	mu                              sync.Mutex
	cfg                             sentinelconfig.Server
	instance                        string
	current                         *computeGeneration
	sessions                        map[string]*computeServerSession
	active, queued                  int
	reserved                        int64
	changed                         chan struct{}
	draining                        bool
	closed                          bool
	goSuccess, sdkSuccess, failures uint64
	cancel                          context.CancelFunc
	reaper                          sync.WaitGroup
	sessionWG                       sync.WaitGroup
	closeOnce                       sync.Once
	handler                         http.Handler
}

func NewComputeServer(cfg sentinelconfig.Server) (*ComputeServer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := &ComputeServer{instance: uuid.NewString(), sessions: map[string]*computeServerSession{}, changed: make(chan struct{})}
	if err := s.UpdateConfig(cfg); err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sentinel/health", s.health)
	mux.HandleFunc("POST /v1/sentinel/sessions", s.create)
	mux.HandleFunc("POST /v1/sentinel/sessions/{id}/{operation}", s.operation)
	mux.HandleFunc("DELETE /v1/sentinel/sessions/{id}", s.delete)
	s.handler = mux
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.reaper.Go(func() { s.reap(ctx) })
	return s, nil
}

func (s *ComputeServer) UpdateConfig(cfg sentinelconfig.Server) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	// Clone pointers/slices so management mutation cannot change a pinned generation.
	data, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	if err = json.Unmarshal(data, &cfg); err != nil {
		return err
	}
	policy, err := sentinelcompat.Compile(cfg.GoVMCompatibility)
	if err != nil {
		return err
	}
	l := cfg.Limits()
	s.mu.Lock()
	if s.draining || s.closed {
		s.mu.Unlock()
		return errors.New("Sentinel solver is closing")
	}
	if s.current != nil {
		old := s.cfg.Limits()
		if s.current.sdk == cfg.SDKFallbackEnabled && old.SDKWorkers == l.SDKWorkers && old.SDKQueueSize == l.SDKQueueSize && old.SDKCacheVersions == l.SDKCacheVersions && reflect.DeepEqual(s.current.rules, cfg.GoVMCompatibility.Resolved()) {
			s.cfg = cfg
			s.signalLocked()
			s.mu.Unlock()
			return nil
		}
	}
	s.mu.Unlock()
	gen := &computeGeneration{rules: cfg.GoVMCompatibility.Resolved(), policy: policy, sdk: cfg.SDKFallbackEnabled}
	gen.manager = NewRuntimeManager(RuntimeConfig{Compatibility: policy, Enabled: cfg.SDKFallbackEnabled, Workers: l.SDKWorkers, QueueSize: l.SDKQueueSize, CacheVersions: l.SDKCacheVersions})
	s.mu.Lock()
	if s.closed || s.draining {
		s.mu.Unlock()
		gen.close()
		return errors.New("Sentinel solver is closed")
	}
	old := s.current
	s.current = gen
	s.cfg = cfg
	closeOld := old.retireLocked()
	s.signalLocked()
	s.mu.Unlock()
	if closeOld {
		old.close()
	}
	return nil
}

func (s *ComputeServer) signalLocked() { close(s.changed); s.changed = make(chan struct{}) }

func (s *ComputeServer) Snapshot() ComputeServerSnapshot {
	s.mu.Lock()
	out := ComputeServerSnapshot{Enabled: s.cfg.Enabled, Draining: s.draining, Instance: s.instance, Protocol: ComputeProtocol, Active: s.active, Queued: s.queued, Sessions: len(s.sessions), ReservedBytes: s.reserved, GoSuccess: s.goSuccess, SDKSuccess: s.sdkSuccess, Failures: s.failures, Limits: s.cfg.Limits(), RulesHash: s.current.policy.Version()}
	manager := s.current.manager
	s.mu.Unlock()
	out.SDK = manager.Snapshot()
	return out
}

func (s *ComputeServer) owner(r *http.Request) ([32]byte, bool) {
	var empty [32]byte
	key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if key == r.Header.Get("Authorization") || len(key) > 4096 {
		return empty, false
	}
	digest := sha256.Sum256([]byte(key))
	found := 0
	s.mu.Lock()
	for _, allowed := range s.cfg.APIKeys {
		expected := sha256.Sum256([]byte(allowed))
		found |= subtle.ConstantTimeCompare(digest[:], expected[:])
	}
	closed := s.closed
	s.mu.Unlock()
	return digest, found == 1 && !closed
}

func (s *ComputeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	if _, ok := s.owner(r); !ok {
		s.write(w, http.StatusUnauthorized, sentinelComputeResponse{Error: computeError("unauthorized", true, nil)})
		return
	}
	s.handler.ServeHTTP(w, r)
}

func (s *ComputeServer) health(w http.ResponseWriter, r *http.Request) {
	snapshot := s.Snapshot()
	snapshot.Capabilities = []string{sentinelBrowserRegionCapability}
	status := http.StatusOK
	if !snapshot.Enabled || snapshot.Draining {
		status = http.StatusServiceUnavailable
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(snapshot)
}

func (s *ComputeServer) write(w http.ResponseWriter, status int, out sentinelComputeResponse) {
	out.Capabilities = []string{sentinelBrowserRegionCapability}
	out.Version = ComputeProtocol
	out.Instance = s.instance
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(out)
}

func (s *ComputeServer) acquire(ctx context.Context, reservation int64) (func(int64), error) {
	s.mu.Lock()
	queued := false
	for {
		l := s.cfg.Limits()
		workers := l.GoWorkers
		if workers == 0 {
			workers = runtime.GOMAXPROCS(0)
		}
		if s.closed {
			if queued {
				s.queued--
			}
			s.mu.Unlock()
			return nil, computeError("unavailable", true, nil)
		}
		if s.active < workers && s.reserved+reservation <= int64(l.MemoryBudgetMiB)<<20 {
			if queued {
				s.queued--
			}
			s.active++
			s.reserved += reservation
			s.mu.Unlock()
			return func(retained int64) {
				s.mu.Lock()
				s.active--
				s.reserved -= reservation - retained
				s.signalLocked()
				s.mu.Unlock()
			}, nil
		}
		if !queued {
			if s.queued >= l.QueueSize {
				s.mu.Unlock()
				return nil, computeError("busy", true, nil)
			}
			s.queued++
			queued = true
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			s.mu.Lock()
			s.queued--
			s.mu.Unlock()
			return nil, ctx.Err()
		case <-changed:
		}
		s.mu.Lock()
	}
}

func decodeComputeRequest(w http.ResponseWriter, r *http.Request) (sentinelComputeRequest, error) {
	var in sentinelComputeRequest
	r.Body = http.MaxBytesReader(w, r.Body, sentinelComputeMaxBody)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&in); err != nil {
		return in, computeError("invalid_input", false, err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return in, computeError("invalid_input", false, err)
	}
	if in.Version != ComputeProtocol {
		return in, computeError("unsupported_protocol", true, nil)
	}
	if _, err := uuid.Parse(in.SessionID); err != nil {
		return in, computeError("invalid_input", false, nil)
	}
	if _, err := uuid.Parse(in.OperationID); err != nil {
		return in, computeError("invalid_input", false, nil)
	}
	if in.BudgetMillis < 1 || in.BudgetMillis > 3600_000 {
		return in, computeError("invalid_input", false, nil)
	}
	return in, nil
}

func operationHash(in sentinelComputeRequest, operation string) [32]byte {
	in.BudgetMillis = 0
	body, _ := json.Marshal(in)
	return sha256.Sum256(append([]byte(operation+"\x00"), body...))
}

func (s *ComputeServer) rpc(w http.ResponseWriter, r *http.Request, operation string, create bool) {
	startedAt := time.Now()
	// Reading/admission is bounded independently of caller-supplied JSON.
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(30 * time.Second))
	// This connection may serve a normal proxy request after this RPC.
	defer func() { _ = http.NewResponseController(w).SetReadDeadline(time.Time{}) }()
	readCtx, readCancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer readCancel()
	reservation := computeRPCReservation
	if create {
		reservation += computeSessionReservation
	}
	retained := int64(0)
	release, err := s.acquire(readCtx, reservation)
	if err != nil {
		s.write(w, 503, sentinelComputeResponse{Error: classifyComputeError(err)})
		return
	}
	defer func() { release(retained) }()
	in, err := decodeComputeRequest(w, r)
	if err != nil {
		s.write(w, 400, sentinelComputeResponse{Error: classifyComputeError(err)})
		return
	}
	if !create && r.PathValue("id") != in.SessionID {
		s.write(w, 400, sentinelComputeResponse{Error: computeError("invalid_input", false, nil)})
		return
	}
	remaining := time.Duration(in.BudgetMillis)*time.Millisecond - time.Since(startedAt)
	if remaining <= 0 {
		s.write(w, 503, sentinelComputeResponse{Error: computeError("budget_exhausted", true, nil)})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), remaining)
	defer cancel()
	owner, authorized := s.owner(r)
	if !authorized {
		s.write(w, 401, sentinelComputeResponse{Error: computeError("unauthorized", true, nil)})
		return
	}
	s.mu.Lock()
	session := s.sessions[in.SessionID]
	if session != nil && session.owner != owner {
		s.mu.Unlock()
		s.write(w, 404, sentinelComputeResponse{Error: computeError("session_unavailable", true, nil)})
		return
	}
	if create && session == nil {
		l := s.cfg.Limits()
		if !s.cfg.Enabled || s.draining || s.closed || len(s.sessions) >= l.MaxSessions || s.reserved > int64(l.MemoryBudgetMiB)<<20 {
			s.mu.Unlock()
			s.write(w, 503, sentinelComputeResponse{Error: computeError("busy", true, nil)})
			return
		}
		if in.Input == nil || in.Challenge != nil {
			s.mu.Unlock()
			s.write(w, 400, sentinelComputeResponse{Error: computeError("invalid_input", false, nil)})
			return
		}
		sessionCtx, sessionCancel := context.WithCancel(context.Background())
		state, errState := s.current.newState(sessionCtx, *in.Input, s.current.policy, ComputeHooks{}, false)
		if errState != nil {
			sessionCancel()
			s.mu.Unlock()
			s.write(w, 400, sentinelComputeResponse{Error: classifyComputeError(errState)})
			return
		}
		session = &computeServerSession{id: in.SessionID, owner: owner, lock: make(chan struct{}, 1), cancel: sessionCancel, state: state, generation: s.current, lastUsed: time.Now(), lease: time.Duration(l.SessionIdleSeconds) * time.Second, cache: map[string]computeCachedOperation{}}
		s.sessions[in.SessionID] = session
		s.current.refs++
		s.sessionWG.Add(1)
		retained = computeSessionReservation
	}
	if session == nil || session.closing {
		s.mu.Unlock()
		s.write(w, 404, sentinelComputeResponse{Error: computeError("session_unavailable", true, nil)})
		return
	}
	session.lastUsed = time.Now()
	s.mu.Unlock()
	status, out := s.perform(ctx, cancel, session, in, operation, create)
	// A slow HTTP writer does not own a compute session or its worker.
	s.write(w, status, out)
}

func (s *ComputeServer) perform(ctx context.Context, cancel context.CancelFunc, session *computeServerSession, in sentinelComputeRequest, operation string, create bool) (int, sentinelComputeResponse) {
	select {
	case session.lock <- struct{}{}:
	case <-ctx.Done():
		return 503, sentinelComputeResponse{Error: classifyComputeError(ctx.Err())}
	}
	if !s.attachOperation(session, cancel) {
		<-session.lock
		return 404, sentinelComputeResponse{Error: computeError("session_unavailable", true, nil)}
	}
	defer s.detachOperation(session)
	hash := operationHash(in, operation)
	if cached, ok := session.cache[in.OperationID]; ok {
		if cached.hash != hash {
			return 409, sentinelComputeResponse{Error: computeError("operation_conflict", false, nil)}
		}
		return cached.status, cached.response
	}
	if len(session.cache) >= 3 || create && session.phase != 0 || operation == "solve" && session.phase != 1 || operation == "snapshot" && session.phase != 2 {
		return 409, sentinelComputeResponse{Error: computeError("operation_conflict", false, nil)}
	}
	if session.state.ctx.Err() != nil {
		return 404, sentinelComputeResponse{Error: computeError("session_unavailable", true, nil)}
	}
	stopCancellation := context.AfterFunc(ctx, session.cancel)
	defer stopCancellation()
	var result ComputeResult
	var err error
	switch operation {
	case "create":
		result, err = session.state.requirements(ctx)
	case "solve":
		if in.Challenge == nil || in.Input != nil {
			err = computeError("invalid_input", false, nil)
		} else {
			result, err = session.state.solve(ctx, *in.Challenge)
		}
	case "snapshot":
		if in.Challenge != nil || in.Input != nil {
			err = computeError("invalid_input", false, nil)
		} else {
			result, err = session.state.snapshot(ctx)
		}
	default:
		err = computeError("invalid_input", false, nil)
	}
	if !stopCancellation() {
		// A scheduled cancellation must be visible before the next operation.
		session.cancel()
	}
	out := sentinelComputeResponse{SessionID: session.id, Result: result, Rules: session.generation.rules, RulesHash: session.generation.policy.Version(), SDKURL: session.state.input.SDKURL, SDKSHA256: session.state.input.SDKSHA256}
	status := 200
	if err != nil {
		out.Error = classifyComputeError(err)
		status = 503
		if !out.Error.Retryable {
			status = 400
		}
	} else {
		session.phase++
	}
	encoded, _ := json.Marshal(out)
	if len(encoded) > sentinelComputeMaxBody {
		out.Result = ComputeResult{}
		out.Error = computeError("safety_limit", false, nil)
		status = 400
	}
	session.cache[in.OperationID] = computeCachedOperation{hash, out, status}
	s.mu.Lock()
	if err != nil {
		s.failures++
	} else if result.Engine == "sdk" {
		s.sdkSuccess++
	} else {
		s.goSuccess++
	}
	s.mu.Unlock()
	return status, out
}

func (s *ComputeServer) create(w http.ResponseWriter, r *http.Request) {
	s.rpc(w, r, "create", true)
}
func (s *ComputeServer) operation(w http.ResponseWriter, r *http.Request) {
	operation := r.PathValue("operation")
	if operation == "keepalive" {
		owner, _ := s.owner(r)
		s.mu.Lock()
		session := s.sessions[r.PathValue("id")]
		ok := session != nil && session.owner == owner && !session.closing
		if ok {
			session.lastUsed = time.Now()
		}
		s.mu.Unlock()
		if !ok {
			s.write(w, 404, sentinelComputeResponse{Error: computeError("session_unavailable", true, nil)})
			return
		}
		s.write(w, 200, sentinelComputeResponse{SessionID: session.id})
		return
	}
	if operation != "solve" && operation != "snapshot" {
		s.write(w, 404, sentinelComputeResponse{Error: computeError("invalid_input", false, nil)})
		return
	}
	s.rpc(w, r, operation, false)
}

// The caller holds session.lock. Publish cancellation atomically with the
// retirement check so a concurrent shutdown cannot miss this operation.
func (s *ComputeServer) attachOperation(session *computeServerSession, cancel context.CancelFunc) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if session.closing {
		return false
	}
	session.active = cancel
	return true
}

func (s *ComputeServer) detachOperation(session *computeServerSession) {
	s.mu.Lock()
	session.active = nil
	s.mu.Unlock()
	<-session.lock
}

// A nonzero sweep time must still identify an expired session under the
// lock. A keepalive can refresh the lease after the initial scan.
func (s *ComputeServer) retire(session *computeServerSession, sweep time.Time) {
	s.mu.Lock()
	if session.closing || (!sweep.IsZero() && sweep.Sub(session.lastUsed) <= session.lease) {
		s.mu.Unlock()
		return
	}
	session.closing = true
	active := session.active
	s.mu.Unlock()
	if active != nil {
		active()
	}
	session.cancel()
	go func() {
		defer s.sessionWG.Done()
		session.lock <- struct{}{}
		session.state.close()
		session.cache = nil
		s.mu.Lock()
		delete(s.sessions, session.id)
		s.reserved -= computeSessionReservation
		closeGen := session.generation.releaseLocked()
		s.signalLocked()
		s.mu.Unlock()
		<-session.lock
		if closeGen {
			session.generation.close()
		}
	}()
}
func (s *ComputeServer) delete(w http.ResponseWriter, r *http.Request) {
	owner, _ := s.owner(r)
	s.mu.Lock()
	session := s.sessions[r.PathValue("id")]
	s.mu.Unlock()
	if session != nil && session.owner == owner {
		s.retire(session, time.Time{})
	}
	s.write(w, 200, sentinelComputeResponse{})
}
func (s *ComputeServer) reap(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			s.mu.Lock()
			expired := []*computeServerSession{}
			for _, session := range s.sessions {
				if now.Sub(session.lastUsed) > session.lease {
					expired = append(expired, session)
				}
			}
			s.mu.Unlock()
			for _, session := range expired {
				s.retire(session, now)
			}
		}
	}
}

// Drain stops new sessions while existing sessions keep their generation until completion.
func (s *ComputeServer) Drain(ctx context.Context) {
	s.mu.Lock()
	s.draining = true
	s.signalLocked()
	s.mu.Unlock()
	for {
		s.mu.Lock()
		empty := len(s.sessions) == 0
		changed := s.changed
		s.mu.Unlock()
		if empty {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		}
	}
}
func (s *ComputeServer) Close() {
	s.closeOnce.Do(s.shutdown)
}

func (s *ComputeServer) shutdown() {
	s.mu.Lock()
	s.closed = true
	s.draining = true
	all := []*computeServerSession{}
	for _, v := range s.sessions {
		all = append(all, v)
	}
	closeCurrent := s.current.retireLocked()
	gen := s.current
	s.signalLocked()
	s.mu.Unlock()
	if s.cancel != nil {
		s.cancel()
	}
	s.reaper.Wait()
	for _, session := range all {
		s.retire(session, time.Time{})
	}
	if closeCurrent {
		gen.close()
	}
	s.sessionWG.Wait()
}

func decodeComputeResponse(body []byte, out *sentinelComputeResponse) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	// Ignore additive response metadata within v1 so node-only upgrades remain compatible.
	if err := decoder.Decode(out); err != nil {
		return computeError("invalid_response", true, err)
	}
	if decoder.Decode(&struct{}{}) != io.EOF || out.Version != ComputeProtocol {
		return computeError("unsupported_protocol", true, nil)
	}
	return nil
}
