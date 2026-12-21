package executor

import (
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"time"
)

func antigravityCreditsDisabled(auth *cliproxyauth.Auth, now time.Time) bool {
	state := auth.AntigravityCreditsState().Failure(cliproxyauth.AntigravityCreditsCredentialKey(auth), now)
	return state.PermanentlyDisabled || state.DisabledUntil.After(now)
}

func antigravityShouldUseCreditsDirect(cfg *config.Config, auth *cliproxyauth.Auth, modelName string, requested bool, now time.Time) bool {
	if !antigravityCreditsRetryEnabled(cfg) {
		return false
	}
	if antigravityCreditsDisabled(auth, now) {
		return false
	}
	return requested || antigravityShouldPreferCredits(auth, modelName, now)
}

func recordAntigravityCreditsFailure(auth *cliproxyauth.Auth, now time.Time) {
	auth.AntigravityCreditsState().Disable(cliproxyauth.AntigravityCreditsCredentialKey(auth), now, now.Add(antigravityCreditsAutoDisableDuration))
}

func markAntigravityCreditsAvailable(auth *cliproxyauth.Auth, now time.Time) {
	auth.AntigravityCreditsState().MarkAvailable(cliproxyauth.AntigravityCreditsCredentialKey(auth), now)
}

func markAntigravityCreditsPermanentlyDisabled(auth *cliproxyauth.Auth) {
	auth.AntigravityCreditsState().Disable(cliproxyauth.AntigravityCreditsCredentialKey(auth), time.Now(), time.Time{})
}

func antigravityShouldPreferCredits(auth *cliproxyauth.Auth, model string, now time.Time) bool {
	_, prefer := auth.AntigravityCreditsState().Deadlines(model, now)
	return prefer
}

func markAntigravityPreferCredits(auth *cliproxyauth.Auth, model string, now time.Time, retryAfter *time.Duration) {
	until := now.Add(antigravityCreditsRetryTTL)
	if retryAfter != nil && *retryAfter > 0 {
		until = now.Add(*retryAfter)
	}
	auth.AntigravityCreditsState().Prefer(model, now, until)
}

func clearAntigravityPreferCredits(auth *cliproxyauth.Auth, model string) {
	auth.AntigravityCreditsState().Prefer(model, time.Time{}, time.Time{})
}

func antigravityIsInShortCooldown(auth *cliproxyauth.Auth, model string, now time.Time) (bool, time.Duration) {
	wait, _ := auth.AntigravityCreditsState().Deadlines(model, now)
	return wait > 0, wait
}

func markAntigravityShortCooldown(auth *cliproxyauth.Auth, model string, now time.Time, duration time.Duration) {
	auth.AntigravityCreditsState().CoolDown(model, now, now.Add(duration))
}
