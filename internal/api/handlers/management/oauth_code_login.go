package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// HTTP redirects and pasted callbacks share one private, single-item inbox.
// Only the compatibility reader accesses files. A callback does not end the
// cancellation window, which stays open until the existing save transition.
type oauthCallback struct {
	Code  string `json:"code"`
	State string `json:"state"`
	Error string `json:"error"`
}

func (s *oauthSessionStore) submitCallback(provider, state, code, message string) error {
	canonical, err := NormalizeOAuthProvider(provider)
	if err != nil {
		return err
	}
	state = strings.TrimSpace(state)
	if err := ValidateOAuthState(state); err != nil {
		return err
	}
	if isCodexRecoveryState(state) && canonical != "codex" {
		return errOAuthSessionNotPending
	}
	code = strings.TrimSpace(code)
	if strings.TrimSpace(message) != "" {
		code, message = "", "authorization_denied"
	} else {
		message = ""
		if code == "" || strings.ContainsAny(code, "\r\n\x00") || (isCodexRecoveryState(state) && len(code) > 8192) {
			return errInvalidOAuthState
		}
	}
	return s.deliver(state, canonical, nil, oauthCallback{Code: code, State: state, Error: message})
}

// The expected inbox pins a compatibility read to the original session even
// if that session was canceled while reading the legacy file.
func (s *oauthSessionStore) deliver(state, provider string, expected chan oauthCallback, cb oauthCallback) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.purgeExpiredLocked(time.Now())
	session, ok := s.sessions[state]
	if !ok || session.Provider != provider || session.Status != "" || session.Phase != oauthSessionPhasePending ||
		session.callback == nil || session.callbackSubmitted || expected != nil && session.callback != expected {
		return errOAuthSessionNotPending
	}
	session.callbackSubmitted = true
	s.sessions[state] = session
	session.callback <- cb
	return nil
}

func (s *oauthSessionStore) waitCodeCallback(ctx context.Context, dir, provider, state string) (oauthCallback, bool) {
	cb, err := s.waitForCallback(ctx, dir, provider, state)
	if err != nil && ctx.Err() == nil && !errors.Is(err, errOAuthSessionNotPending) {
		s.SetError(state, "Invalid OAuth callback")
	}
	return cb, err == nil
}

var errCallbackTimeout = errors.New("Timeout waiting for OAuth callback")

func (s *oauthSessionStore) waitForCallback(ctx context.Context, dir, provider, state string) (oauthCallback, error) {
	if ctx.Err() != nil {
		return oauthCallback{}, errCallbackTimeout
	}
	session, ok := s.Get(state)
	inbox := session.callback
	if !ok || session.Provider != provider || inbox == nil || ValidateOAuthState(state) != nil {
		return oauthCallback{}, errOAuthSessionNotPending
	}
	receive := func(cb oauthCallback) (oauthCallback, error) {
		current, ok := s.Get(state)
		if ctx.Err() != nil || !ok || current.callback != inbox || current.Status != "" || current.Phase != oauthSessionPhasePending {
			return oauthCallback{}, errOAuthSessionNotPending
		}
		return cb, nil
	}
	// Targeted recovery has always been memory-only.
	var tick <-chan time.Time
	if dir != "" && !isCodexRecoveryState(state) {
		interval := 500 * time.Millisecond
		if provider == "google-ultra" {
			interval = 250 * time.Millisecond
		}
		timer := time.NewTicker(interval)
		defer timer.Stop()
		tick = timer.C
	}
	for {
		select {
		case cb := <-inbox:
			return receive(cb)
		default:
		}
		if tick != nil {
			if !s.IsPending(state, provider) {
				return oauthCallback{}, errOAuthSessionNotPending
			}
			cb, err := readLegacyOAuthCallback(dir, provider, state)
			if err == nil {
				if err = s.deliver(state, provider, inbox, cb); err != nil && !errors.Is(err, errOAuthSessionNotPending) {
					return oauthCallback{}, err
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				// An HTTP submission may have won while reading the compatibility file.
				select {
				case cb := <-inbox:
					return receive(cb)
				default:
					return oauthCallback{}, err
				}
			}
		}
		select {
		case <-ctx.Done():
			return oauthCallback{}, errCallbackTimeout
		case cb := <-inbox:
			return receive(cb)
		case <-tick:
		}
	}
}

func readLegacyOAuthCallback(dir, provider, state string) (oauthCallback, error) {
	path := filepath.Join(dir, fmt.Sprintf(".oauth-%s-%s.oauth", provider, state))
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return oauthCallback{}, os.ErrNotExist
	}
	if err != nil {
		return oauthCallback{}, errors.New("Failed to read OAuth callback")
	}
	defer os.Remove(path)
	defer file.Close()
	const maxCallback = 1 << 20
	data, err := io.ReadAll(io.LimitReader(file, maxCallback+1))
	defer clear(data)
	if err != nil {
		return oauthCallback{}, errors.New("Failed to read OAuth callback")
	}
	var cb oauthCallback
	if len(data) > maxCallback || json.Unmarshal(data, &cb) != nil {
		return oauthCallback{}, errors.New("Invalid OAuth callback")
	}
	if cb.Error != "" {
		cb.Code, cb.Error = "", "authorization_denied"
	}
	return cb, nil
}
