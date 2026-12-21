package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	credits "github.com/router-for-me/CLIProxyAPI/v6/internal/antigravitycredits"
)

type antigravityUseCreditsContextKey struct{}

// WithAntigravityCredits returns a child context that signals the executor to
// inject enabledCreditTypes into the request payload.
func WithAntigravityCredits(ctx context.Context) context.Context {
	return context.WithValue(ctx, antigravityUseCreditsContextKey{}, true)
}

// AntigravityCreditsRequested reports whether the context carries the credits flag.
func AntigravityCreditsRequested(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(antigravityUseCreditsContextKey{}).(bool)
	return v
}

// AntigravityCreditsHint stores the latest known AI credits state for one auth.
type AntigravityCreditsHint credits.Hint

// AntigravityCreditsHintRefreshInterval controls when a cached credits hint becomes stale.
const AntigravityCreditsHintRefreshInterval = credits.RefreshInterval

// IsFresh reports whether the hint can still be used for routing decisions.
func (h AntigravityCreditsHint) IsFresh(now time.Time) bool {
	return credits.Hint(h).IsFresh(now)
}

// BlocksRouting reports whether a negative hint is still authoritative for routing.
func (h AntigravityCreditsHint) BlocksRouting(now time.Time) bool {
	return credits.Hint(h).BlocksRouting(now)
}

// MatchesAuth reports whether a hint belongs to the current credential generation.
func (h AntigravityCreditsHint) MatchesAuth(auth *Auth) bool {
	return h.CredentialKey != "" && auth != nil && h.CredentialKey == AntigravityCreditsCredentialKey(auth)
}

// AntigravityCreditsCredentialKey returns an in-memory identity for credits state.
func AntigravityCreditsCredentialKey(auth *Auth) string {
	if auth == nil {
		return ""
	}
	var accessToken, refreshToken string
	if auth.Metadata != nil {
		if value := auth.Metadata["access_token"]; value != nil {
			accessToken = strings.TrimSpace(fmt.Sprint(value))
		}
		if value := auth.Metadata["refresh_token"]; value != nil {
			refreshToken = strings.TrimSpace(fmt.Sprint(value))
		}
	}
	sum := sha256.Sum256([]byte(accessToken + "\x00" + refreshToken))
	return auth.RuntimeInstanceID() + ":" + hex.EncodeToString(sum[:8])
}

// SetAntigravityCreditsHint sets a standalone hint. Managed credentials
// accept an explicit hint only when it identifies their exact runtime key.
func SetAntigravityCreditsHint(authID string, hint AntigravityCreditsHint) {
	credits.Standalone.Store(authID, credits.Hint(hint))
}

// GetAntigravityCreditsHint reads the ID-only compatibility scope.
func GetAntigravityCreditsHint(authID string) (AntigravityCreditsHint, bool) {
	hint, ok := credits.Standalone.Lookup(authID).Hint()
	return AntigravityCreditsHint(hint), ok
}

// HasKnownAntigravityCreditsHint checks the ID-only compatibility scope.
func HasKnownAntigravityCreditsHint(authID string) bool {
	hint, ok := GetAntigravityCreditsHint(authID)
	return ok && hint.Known
}

// AntigravityCreditsState is shared by clones of one credential instance.
// Only unmanaged credentials fall back to legacy ID-only storage.
func (a *Auth) AntigravityCreditsState() *credits.Account {
	if a == nil || strings.TrimSpace(a.ID) == "" {
		return nil
	}
	owner := a.instanceState
	if owner == nil {
		return credits.Standalone.ForID(a.ID)
	}
	if owner.retired.Load() {
		return nil
	}
	current := owner.credits.Load()
	if current == nil {
		fresh := &credits.Account{}
		if owner.credits.CompareAndSwap(nil, fresh) {
			current = fresh
		} else {
			current = owner.credits.Load()
		}
		if owner.retired.Load() {
			current.Close()
			return nil
		}
	}
	return current
}

// AntigravityCreditsHint reads the latest hint for this installation.
func (a *Auth) AntigravityCreditsHint() (AntigravityCreditsHint, bool) {
	if a == nil || a.RuntimeInstanceRetired() {
		return AntigravityCreditsHint{}, false
	}
	if a.instanceState != nil {
		if hint, ok := a.instanceState.credits.Load().Hint(); ok {
			current := AntigravityCreditsHint(hint)
			if current.MatchesAuth(a) {
				return current, true
			}
		}
	}
	legacy, ok := GetAntigravityCreditsHint(a.ID)
	if ok && legacy.MatchesAuth(a) {
		return legacy, true
	}
	return AntigravityCreditsHint{}, false
}

// One uninterrupted period of explicit permission. Disabling credits revokes
// pending fallbacks. Re-enabling must never grant them to older requests.
type creditsPermission struct{ revoked atomic.Bool }

func (permit *creditsPermission) active() bool {
	return permit != nil && !permit.revoked.Load()
}

func (permit *creditsPermission) publish(enabled bool) *creditsPermission {
	if !enabled {
		if permit != nil {
			permit.revoked.Store(true)
		}
		return nil
	}
	if permit.active() {
		return permit
	}
	return &creditsPermission{}
}

// AntigravityCreditsAllowed checks the logical request's permission. A
// standalone executor still applies its own configuration in all cases.
func AntigravityCreditsAllowed(ctx context.Context) bool {
	policy := routingPolicyFromContext(ctx)
	return policy == nil || !policy.configured || policy.credits.active()
}
