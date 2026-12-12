package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
)

// RefreshAntigravityAfterUnauthorized refreshes an Antigravity credential after
// an upstream request rejects the supplied access token. Concurrent callers for
// the same credential share the existing request refresh lock.
func (m *Manager) RefreshAntigravityAfterUnauthorized(ctx context.Context, id, failedAccessToken string) (*Auth, error) {
	return m.refreshAntigravityForRequest(ctx, id, failedAccessToken)
}

// RefreshXAIAfterUnauthorized reuses synchronized OAuth rotation for management
// queries. A replacement account must never inherit a stale query's refresh.
func (m *Manager) RefreshXAIAfterUnauthorized(ctx context.Context, expected *Auth) (*Auth, error) {
	if expected == nil || !strings.EqualFold(expected.Provider, "xai") {
		return nil, errors.New("Grok credential required")
	}
	return m.refreshProviderForRequestSynchronized(ctx, expected.ID, authAccessToken(expected), "xai", expected, func(current *Auth) error {
		if !runtimeMetadataMutationMatchesCurrent(current, expected) &&
			(expected.requestRefreshFamilyID == "" || current.requestRefreshFamilyID != expected.requestRefreshFamilyID) {
			return runtimeAuthInstanceRetiredError()
		}
		if strings.TrimSpace(current.Attributes["api_key"]) != "" || !authHasRefreshCredential(current) {
			return errors.New("Grok OAuth refresh credential required")
		}
		return nil
	})
}

// RefreshChatGPTWebForRequest refreshes and installs one ChatGPT Web
// credential through the request-time synchronization path.
func (m *Manager) RefreshChatGPTWebForRequest(ctx context.Context, expected *Auth) (*Auth, error) {
	if expected == nil {
		return nil, errors.New("chatgpt-web credential is nil")
	}
	if !strings.EqualFold(strings.TrimSpace(expected.Provider), "chatgpt-web") {
		return nil, fmt.Errorf("credential provider %q is not chatgpt-web", expected.Provider)
	}
	return m.waitForChatGPTWebRequestRefresh(
		ctx,
		expected.ID,
		authAccessToken(expected),
		expected,
		false,
	)
}

// LinkedCodexSourceToken is the non-secret subset a linked ChatGPT Web
// credential may inherit from its Codex source.
type LinkedCodexSourceToken struct {
	AccessToken string
	Expired     string
	Email       string
	AccountID   string
	Identity    string
}

// RefreshLinkedCodexSource refreshes one Codex source under the same per-auth
// lock used by request and background refresh paths.
func (m *Manager) RefreshLinkedCodexSource(ctx context.Context, sourceID, sourceUID, failedAccessToken, expectedIdentity string) (LinkedCodexSourceToken, error) {
	if m == nil {
		return LinkedCodexSourceToken{}, newLinkedCodexSourceError("source_auth_missing", "linked codex credential is unavailable")
	}
	sourceID = strings.TrimSpace(sourceID)
	sourceUID = strings.TrimSpace(sourceUID)
	expectedIdentity = strings.TrimSpace(expectedIdentity)
	if sourceID == "" || sourceUID == "" || expectedIdentity == "" {
		return LinkedCodexSourceToken{}, newLinkedCodexSourceError("source_auth_invalid", "linked codex credential reference is incomplete")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tokenDigest := sha256.Sum256([]byte(strings.TrimSpace(failedAccessToken)))
	identityDigest := sha256.Sum256([]byte(expectedIdentity))
	flightKey := fmt.Sprintf("linked-codex\x00%s\x00%s\x00%x\x00%x", sourceID, sourceUID, identityDigest[:8], tokenDigest[:8])
	resultChannel := m.requestRefreshFlights.DoChan(flightKey, func() (any, error) {
		releaseFlight, errFlight := m.beginRequestRefreshFlight()
		if errFlight != nil {
			return nil, errFlight
		}
		defer releaseFlight()
		workerCtx, cancelWorker := context.WithTimeout(context.WithoutCancel(ctx), chatgptwebauth.DefaultAcquisitionTimeout)
		defer cancelWorker()
		validate := func(source *Auth) error {
			if source == nil || !strings.EqualFold(strings.TrimSpace(source.Provider), "codex") {
				return newLinkedCodexSourceError("source_auth_missing", "linked codex credential is unavailable")
			}
			if (source.Disabled || source.Status == StatusDisabled) && !ChatGPTWebAuthRetainedForDependents(source) {
				return newLinkedCodexSourceError("source_auth_disabled", "linked codex credential is disabled")
			}
			if chatGPTWebIdentityMetadataString(source.Metadata, "credential_uid") != sourceUID {
				return newLinkedCodexSourceError("source_auth_replaced", "linked codex credential identity changed")
			}
			if !linkedCodexSourceIdentityMatches(expectedIdentity, source) {
				return newLinkedCodexSourceError("source_identity_mismatch", "linked codex account identity changed")
			}
			return nil
		}
		return m.refreshProviderForRequestSynchronized(workerCtx, sourceID, failedAccessToken, "codex", nil, validate)
	})
	select {
	case <-ctx.Done():
		return LinkedCodexSourceToken{}, ctx.Err()
	case flightResult := <-resultChannel:
		if flightResult.Err != nil {
			return LinkedCodexSourceToken{}, classifyLinkedCodexSourceRefreshError(flightResult.Err)
		}
		source, ok := flightResult.Val.(*Auth)
		if !ok || source == nil {
			return LinkedCodexSourceToken{}, newLinkedCodexSourceError("source_refresh_unavailable", "codex refresh returned no credential")
		}
		if chatGPTWebIdentityMetadataString(source.Metadata, "credential_uid") != sourceUID {
			return LinkedCodexSourceToken{}, newLinkedCodexSourceError("source_auth_replaced", "linked codex credential identity changed")
		}
		if !linkedCodexSourceIdentityMatches(expectedIdentity, source) {
			return LinkedCodexSourceToken{}, newLinkedCodexSourceError("source_identity_mismatch", "linked codex account identity changed")
		}
		identity := linkedCodexSourceIdentity(source)
		accessToken := chatGPTWebIdentityMetadataString(source.Metadata, "access_token")
		if accessToken == "" {
			return LinkedCodexSourceToken{}, newLinkedCodexSourceError("source_token_unavailable", "linked codex credential has no access token")
		}
		return LinkedCodexSourceToken{
			AccessToken: accessToken,
			Expired:     chatGPTWebIdentityMetadataString(source.Metadata, "expired"),
			Email:       chatGPTWebIdentityMetadataString(source.Metadata, "email"),
			AccountID:   chatGPTWebIdentityMetadataString(source.Metadata, "account_id"),
			Identity:    identity,
		}, nil
	}
}

func linkedCodexSourceIdentity(source *Auth) string {
	if source == nil {
		return ""
	}
	candidate := source.Clone()
	candidate.Provider = "chatgpt-web"
	return ChatGPTWebCredentialReferenceValue(candidate)
}

func linkedCodexSourceIdentityMatches(expected string, source *Auth) bool {
	if source == nil {
		return false
	}
	candidate := source.Clone()
	candidate.Provider = "chatgpt-web"
	return ChatGPTWebCredentialReferenceMatches(expected, candidate)
}

func classifyLinkedCodexSourceRefreshError(err error) error {
	if err == nil {
		return nil
	}
	var coded interface{ ChatGPTWebErrorCode() string }
	if errors.As(err, &coded) {
		return err
	}
	if isRuntimeAuthInstanceRetiredError(err) {
		return newLinkedCodexSourceError("source_auth_replaced", "linked codex credential identity changed")
	}
	lower := strings.ToLower(err.Error())
	switch {
	case strings.Contains(lower, "codex auth not available"):
		return newLinkedCodexSourceError("source_auth_missing", "linked codex credential is unavailable")
	case strings.Contains(lower, "invalid_grant"), strings.Contains(lower, "refresh_token_reused"):
		return newLinkedCodexSourceError("source_auth_invalid", "linked codex credential must be authenticated again")
	default:
		return err
	}
}

type linkedCodexSourceError struct {
	code    string
	message string
}

func newLinkedCodexSourceError(code, message string) *linkedCodexSourceError {
	return &linkedCodexSourceError{code: code, message: message}
}

func (e *linkedCodexSourceError) Error() string               { return e.message }
func (e *linkedCodexSourceError) ChatGPTWebErrorCode() string { return e.code }
