package auth

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

type requestRetryBudgetContextKey struct{}

type requestRetryBudget struct {
	remaining atomic.Int64
}

type requestRoundState struct {
	tried               map[string]struct{}
	attempted           map[string]struct{}
	attemptedByPriority map[int]map[string]struct{}
	blockedProviders    map[string]struct{}
	lastErr             error
	lastErrAuthID       string
}

type runtimeExecutionResponseBody struct {
	io.ReadCloser
	release          func() bool
	once             sync.Once
	retiredAtRelease bool
}

func (b *runtimeExecutionResponseBody) finish() bool {
	if b == nil {
		return false
	}
	b.once.Do(func() {
		if b.release != nil {
			b.retiredAtRelease = b.release()
		}
	})
	return b.retiredAtRelease
}

func (b *runtimeExecutionResponseBody) Read(p []byte) (int, error) {
	n, errRead := b.ReadCloser.Read(p)
	if errRead != nil && b.finish() && !errors.Is(errRead, io.EOF) {
		return n, runtimeAuthInstanceRetiredError()
	}
	return n, errRead
}

func (b *runtimeExecutionResponseBody) Close() (err error) {
	defer b.finish()
	return b.ReadCloser.Close()
}

func runtimeAuthInstanceRetiredError() *Error {
	return &Error{Code: "auth_instance_retired", Message: "selected auth instance was replaced or removed", HTTPStatus: http.StatusServiceUnavailable, Retryable: true}
}

func isRuntimeAuthInstanceRetiredError(err error) bool {
	var authErr *Error
	return errors.As(err, &authErr) && authErr != nil && authErr.Code == "auth_instance_retired"
}

func releaseRetiredAuthRequestSlot(opts cliproxyexecutor.Options) {
	if opts.AuthRequestSlot != nil {
		opts.AuthRequestSlot.Release()
	}
}

func runtimeAuthInstanceRetiredContext(ctx context.Context) bool {
	return ctx != nil && errors.Is(context.Cause(ctx), errRuntimeAuthInstanceRetired)
}

func newRequestRoundState() *requestRoundState {
	return &requestRoundState{
		tried:               make(map[string]struct{}),
		attempted:           make(map[string]struct{}),
		attemptedByPriority: make(map[int]map[string]struct{}),
		blockedProviders:    make(map[string]struct{}),
	}
}

func (s *requestRoundState) ensure() *requestRoundState {
	if s == nil {
		return newRequestRoundState()
	}
	if s.tried == nil {
		s.tried = make(map[string]struct{})
	}
	if s.attempted == nil {
		s.attempted = make(map[string]struct{})
	}
	if s.attemptedByPriority == nil {
		s.attemptedByPriority = make(map[int]map[string]struct{})
	}
	if s.blockedProviders == nil {
		s.blockedProviders = make(map[string]struct{})
	}
	return s
}

func (s *requestRoundState) blockProvider(provider string) {
	if s == nil {
		return
	}
	s = s.ensure()
	provider = strings.ToLower(strings.TrimSpace(provider))
	if provider != "" {
		s.blockedProviders[provider] = struct{}{}
	}
}

func (s *requestRoundState) providerBlocked(provider string) bool {
	if s == nil {
		return false
	}
	s = s.ensure()
	_, blocked := s.blockedProviders[strings.ToLower(strings.TrimSpace(provider))]
	return blocked
}

func (s *requestRoundState) markAttempted(auth *Auth) {
	if s == nil || auth == nil || auth.ID == "" {
		return
	}
	s = s.ensure()
	priority := authPriority(auth)
	s.attempted[auth.ID] = struct{}{}
	attempted := s.attemptedByPriority[priority]
	if attempted == nil {
		attempted = make(map[string]struct{})
		s.attemptedByPriority[priority] = attempted
	}
	attempted[auth.ID] = struct{}{}
}

func (s *requestRoundState) setLastError(auth *Auth, err error) {
	if s == nil {
		return
	}
	s.lastErr = withAuthErrorResponseSource(err, auth, "")
	s.lastErrAuthID = ""
	if auth != nil {
		s.lastErrAuthID = auth.ID
	}
}

func (s *requestRoundState) forgetRetiredAttempt(auth *Auth) {
	if s == nil || auth == nil || auth.ID == "" {
		return
	}
	s = s.ensure()
	delete(s.tried, auth.ID)
	delete(s.attempted, auth.ID)
	for priority, attempted := range s.attemptedByPriority {
		delete(attempted, auth.ID)
		if len(attempted) == 0 {
			delete(s.attemptedByPriority, priority)
		}
	}
}

func waitForRetiredAuthInstanceCleanup(ctx context.Context, auth *Auth) error {
	if auth == nil || !auth.RuntimeInstanceRetired() {
		return nil
	}
	done := auth.RuntimeInstanceCleanupDone()
	if done == nil {
		return nil
	}
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *requestRoundState) attemptedCountAtPriority(priority int) int {
	if s == nil {
		return 0
	}
	s = s.ensure()
	return len(s.attemptedByPriority[priority])
}
