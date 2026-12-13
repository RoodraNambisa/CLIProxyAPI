package auth

import (
	"context"
	"reflect"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
)

// A custom executor can bypass the built-in token exchange. Enforce account
// continuity and reject known-expired replacements before any manager save.
func validateCodexRotation(before, updated *Auth) error {
	if updated == nil {
		return &codex.RefreshOutcomeUnknownError{Stage: "response-decode"}
	}
	storage, _ := before.Storage.(*codex.CodexTokenStorage)
	if before.ID != updated.ID || !isCodexRefreshSource(updated) ||
		!codex.RefreshIdentityMatches(before.Metadata, storage, updated.Metadata) {
		return &codex.RefreshOutcomeUnknownError{Stage: "identity"}
	}
	token := authAccessToken(updated)
	if token == authAccessToken(before) {
		return nil
	}
	if token == "" || strings.ContainsAny(token, " \t\n\r\x00") {
		return &codex.RefreshOutcomeUnknownError{Stage: "response-decode"}
	}
	if expiry, ok := updated.AccessTokenExpirationTime(); ok && !expiry.After(time.Now()) {
		return &codex.RefreshOutcomeUnknownError{Stage: "receipt-expired"}
	}
	return nil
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
