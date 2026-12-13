package auth

import (
	"context"
	"errors"
	"reflect"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
)

var errCodexNoNewAccess = errors.New("Codex refresh did not return a new usable access token")

// Auth.Clone keeps the SDK storage interface. Do not let an in-place executor
// edit the installed token storage or the baseline used for comparison.
func detachCodexRefreshStorage(a *Auth) *codex.CodexTokenStorage {
	storage, _ := a.Storage.(*codex.CodexTokenStorage)
	if storage == nil {
		return nil
	}
	copyStorage := *storage
	copyStorage.Metadata = cloneCodexMetadataValue(storage.Metadata).(map[string]any)
	a.Storage = &copyStorage
	return &copyStorage
}

// Check the executor result after releasing its execution lease but before
// stamping success, installing a replacement or exposing a linked token.
func (m *Manager) checkCodexRefreshResult(ctx context.Context, before, updated *Auth) error {
	if !isCodexRefreshSource(before) {
		return nil
	}
	grant, err := validateCodexRotation(before, updated)
	if err == nil {
		if grant != "" {
			setCodexRotatedGrant(updated, grant)
		}
		return nil
	}
	if before.CodexRefreshGrant() == "" {
		// A custom executor may use an independent source. Avoid spinning
		// if it did not provide new access. There is no grant to mark spent.
		m.recordCodexRefreshFailure(ctx, before, errCodexNoNewAccess)
		return ErrOAuthRefreshUnsupported
	}
	if grant != "" {
		return m.saveCodexGrantOnly(ctx, before, grant)
	}
	if before.codexRefreshBlocked() && errors.Is(err, errCodexNoNewAccess) {
		// A pending receipt must not re-enable its original spent grant.
		return err
	}
	m.recordCodexRefreshFailure(ctx, before, err)
	return err
}

// An identity-checked new grant can survive an ineffective access renewal.
// Never accept new account metadata, an extended expiry on the same token,
// or a last_refresh timestamp as proof that access recovered.
func validateCodexRotation(before, updated *Auth) (string, error) {
	invalid := &codex.RefreshOutcomeUnknownError{Stage: "response-decode"}
	if updated == nil {
		return "", invalid
	}
	storage, _ := before.Storage.(*codex.CodexTokenStorage)
	replacement, _ := updated.Storage.(*codex.CodexTokenStorage)
	if before.ID != updated.ID || !isCodexRefreshSource(updated) ||
		authMetadataString(before, "credential_uid") != authMetadataString(updated, "credential_uid") ||
		!codex.RefreshStorageIdentityMatches(before.Metadata, storage, updated.Metadata, replacement) {
		return "", &codex.RefreshOutcomeUnknownError{Stage: "identity"}
	}
	grant, valid := codexGrantChange(before, updated, storage, replacement)
	if !valid {
		return "", invalid
	}
	token := authAccessToken(updated)
	if token == authAccessToken(before) {
		return grant, errCodexNoNewAccess
	}
	if !codex.ValidBearerToken(token) || replacement != nil &&
		codexStorageFallback(updated, "access_token", "accessToken") != nil && replacement.AccessToken != token {
		return grant, invalid
	}
	for _, key := range []string{"access_token", "accessToken"} {
		if raw, _ := updated.Metadata[key].(string); raw != "" && raw != token {
			return grant, invalid
		}
	}
	if expiry, ok := updated.AccessTokenExpirationTime(); ok && !expiry.After(time.Now()) {
		return grant, &codex.RefreshOutcomeUnknownError{Stage: "receipt-expired"}
	}
	return grant, nil
}

// SDK executors may update only one alias or the storage object. Compare
// each field to its own baseline. Never guess between conflicting rotations.
func codexGrantChange(before, updated *Auth, storage, replacement *codex.CodexTokenStorage) (string, bool) {
	old := before.CodexRefreshGrant()
	var grant string
	accept := func(previous, value string) bool {
		if value == previous || value == "" || value == old {
			return true
		}
		if !codex.ValidRefreshGrant(value) || grant != "" && grant != value {
			return false
		}
		grant = value
		return true
	}
	for _, key := range []string{"refresh_token", "refreshToken"} {
		previous, _ := before.Metadata[key].(string)
		value, ok := updated.Metadata[key].(string)
		if !ok && updated.Metadata[key] != nil || !accept(previous, value) {
			return "", false
		}
	}
	if replacement != nil && updated.CodexRefreshGrant() != "" {
		var previous string
		if storage != nil {
			previous = storage.RefreshToken
		}
		if !accept(previous, replacement.RefreshToken) {
			return "", false
		}
	}
	return grant, true
}

func setCodexRotatedGrant(next *Auth, grant string) {
	if len(next.Metadata) == 0 {
		next.Metadata = make(map[string]any)
	}
	next.Metadata["refresh_token"] = grant
	if _, exists := next.Metadata["refreshToken"]; exists {
		next.Metadata["refreshToken"] = grant
	}
	if storage := detachCodexRefreshStorage(next); storage != nil {
		storage.RefreshToken = grant
		for _, key := range []string{"refresh_token", "refreshToken"} {
			if _, exists := storage.Metadata[key]; exists {
				storage.Metadata[key] = grant
			}
		}
	}
}

func (m *Manager) saveCodexGrantOnly(ctx context.Context, before *Auth, grant string) error {
	next := before.Clone()
	setCodexRotatedGrant(next, grant)
	// Keep the pinned store and source checks. A completed grant rotation
	// must survive caller cancellation, without a successful renewal stamp.
	commit := context.WithoutCancel(ctx)
	installed, applied, err := m.UpdateRefreshedIfCurrent(commit, before, next)
	if err != nil {
		m.recordCodexRefreshFailure(commit, before, errCodexRefreshPersistence)
		return errCodexRefreshPersistence
	}
	if !applied || installed == nil {
		return ErrVerificationConflict
	}
	m.recordCodexRefreshFailure(commit, installed, errCodexNoNewAccess)
	return errCodexNoNewAccess
}

// ApplyCodexRefresh validates the result before projecting it on a private
// snapshot. Direct exchanges and read-only receipt recovery use the same path.
func ApplyCodexRefresh(auth *Auth, data *codex.CodexTokenData) (*Auth, error) {
	if auth == nil || data == nil || data.AccessToken == "" || data.RefreshToken == "" {
		return nil, &codex.RefreshOutcomeUnknownError{Stage: "response-decode"}
	}
	storage, _ := auth.Storage.(*codex.CodexTokenStorage)
	fields := map[string]any{"access_token": data.AccessToken, "id_token": data.IDToken, "account_id": data.AccountID, "email": data.Email}
	if !codex.RefreshIdentityMatches(auth.Metadata, storage, fields) {
		return nil, &codex.RefreshOutcomeUnknownError{Stage: "identity"}
	}
	updated := auth.Clone()
	if len(updated.Metadata) == 0 {
		updated.Metadata = make(map[string]any)
	}
	set := func(key, alias, value string) {
		if value == "" {
			return
		}
		updated.Metadata[key] = value
		if _, ok := updated.Metadata[alias]; ok {
			updated.Metadata[alias] = value
		}
	}
	set("access_token", "accessToken", data.AccessToken)
	set("refresh_token", "refreshToken", data.RefreshToken)
	set("id_token", "idToken", data.IDToken)
	set("account_id", "accountId", data.AccountID)
	if data.Email != "" {
		updated.Metadata["email"] = data.Email
	}
	updated.Metadata["expired"] = data.Expire
	updated.Metadata["last_refresh"] = data.LastRefresh
	updated.Metadata["type"] = "codex"
	if expiry, errExpiry := time.Parse(time.RFC3339, data.Expire); errExpiry != nil || !expiry.After(time.Now()) {
		return nil, &codex.RefreshOutcomeUnknownError{Stage: "receipt-expired"}
	}
	if expiry, ok := updated.AccessTokenExpirationTime(); ok && !expiry.After(time.Now()) {
		return nil, &codex.RefreshOutcomeUnknownError{Stage: "receipt-expired"}
	}
	if storage != nil {
		next := *storage
		data.ApplyRefresh(&next)
		updated.Storage = &next
	}
	return updated, nil
}

// CodexStoreRefreshJournal resolves only a journal advertised by the actual
// store. A custom remote store must not silently fall back to its local mirror.
func CodexStoreRefreshJournal(store any, auth *Auth) (codex.RefreshJournal, error) {
	failure := &codex.RefreshPreSendError{Stage: "claim"}
	if store == nil || isNilJournalValue(store) {
		return nil, failure
	}
	var journal codex.RefreshJournal
	switch source := store.(type) {
	case interface {
		RefreshJournalFor(*Auth) (codex.RefreshJournal, error)
	}:
		var err error
		journal, err = source.RefreshJournalFor(auth)
		if err != nil {
			return nil, failure
		}
	case codex.RefreshJournal:
		journal = source
	}
	if journal == nil || isNilJournalValue(journal) {
		return nil, failure
	}
	return journal, nil
}

func isNilJournalValue(v any) bool {
	value := reflect.ValueOf(v)
	switch value.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Chan, reflect.Func, reflect.Slice, reflect.Interface:
		return value.IsNil()
	}
	return false
}

// Only an explicit operator action can probe these outcomes. The regular
// refresh queue and linked calls remain blocked until a receipt is installed.
func (a *Auth) codexReceiptPending() bool {
	if !a.codexRefreshBlocked() || a.codexRenewal.failure.Code != codex.RefreshOutcomeUnknownCode {
		return false
	}
	switch a.codexRenewal.failure.Stage {
	case "pending", "receipt-write", "receipt-read", "receipt-expired", "claim", "claim-probe":
		return true
	}
	return false
}

func readPendingCodexRefresh(ctx context.Context, baseline *Auth) (*Auth, error) {
	journal := codex.RefreshJournalFromContext(ctx)
	if journal == nil {
		store, _ := codex.RefreshStoreBinding(ctx)
		var err error
		journal, err = CodexStoreRefreshJournal(store, baseline)
		if err != nil {
			return nil, &codex.RefreshOutcomeUnknownError{Stage: "receipt-read"}
		}
	}
	data, err := codex.ReadRefreshReceipt(ctx, journal, baseline.CodexRefreshGrant())
	if err != nil {
		return nil, err
	}
	return ApplyCodexRefresh(baseline, data)
}
