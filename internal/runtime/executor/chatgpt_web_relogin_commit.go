package executor

import (
	"context"
	"errors"
	"strings"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// Login callbacks may supply their own persistence context. Restrict them
// to conditional updates of the original installation in the original store.
type webReloginDirectory interface {
	GetByID(string) (*cliproxyauth.Auth, bool)
	WithCredentialStoreRevision(context.Context, uint64) context.Context
	MutateRuntimeMetadataIfCurrent(context.Context, *cliproxyauth.Auth, func(*cliproxyauth.Auth)) (*cliproxyauth.Auth, bool, error)
	UpdateChatGPTWebReloginIfCurrent(context.Context, *cliproxyauth.Auth, *cliproxyauth.Auth) (*cliproxyauth.Auth, bool, error)
}

type webReloginCommit struct {
	directory webReloginDirectory
	expected  *cliproxyauth.Auth
	key       reloginKey
}

func (c webReloginCommit) current() (*cliproxyauth.Auth, bool) {
	latest, ok := c.directory.GetByID(c.expected.ID)
	return latest, ok && chatGPTWebReloginGenerationKey(latest) == c.key.generation
}

func (c webReloginCommit) superseded() (*cliproxyauth.Auth, bool, error) {
	latest, _ := c.directory.GetByID(c.expected.ID)
	return cloneChatGPTWebAuth(latest), false, chatgptwebauth.ErrCredentialSuperseded
}

func (c webReloginCommit) writeContext(ctx context.Context) context.Context {
	return c.directory.WithCredentialStoreRevision(ctx, c.key.store)
}

func (c webReloginCommit) install(ctx context.Context, result *chatgptwebauth.Credential, errLogin error, now time.Time) (*cliproxyauth.Auth, bool, error) {
	result.RecordLifecycleFailure(errLogin)
	updated := applyChatGPTWebCredential(c.expected, result)
	updateCtx := c.writeContext(ctx)
	if result.LifecycleState == chatgptwebauth.LifecycleDead &&
		strings.EqualFold(strings.TrimSpace(result.LifecycleReason), "invalid_passkey_response") {
		clearChatGPTWebUnauthorizedCooldown(updated, now)
		// The dead lifecycle supersedes stale unauthorized cooldowns. Preserve
		// the explicitly cleared runtime state instead of carrying it forward
		// again from the currently installed credential during the update.
		updateCtx = cliproxyauth.WithSkipStateCarryForward(updateCtx)
	}
	if errLogin != nil {
		updated.LastError = cliproxyauth.NewProviderError(updated, errLogin)
	} else {
		updated.LastError = nil
	}
	installed, current, errUpdate := c.directory.UpdateChatGPTWebReloginIfCurrent(
		updateCtx,
		c.expected,
		updated,
	)
	if errUpdate != nil {
		if latest, ok := c.current(); latest != nil && !ok {
			return cloneChatGPTWebAuth(latest), false, chatgptwebauth.ErrCredentialSuperseded
		}
		return nil, false, errUpdate
	}
	if !current {
		return c.superseded()
	}
	return cloneChatGPTWebAuth(installed), true, errLogin
}

func (c webReloginCommit) persistWebAuthn(
	ctx context.Context,
	updated chatgptwebauth.WebAuthnCredential,
) (chatgptwebauth.WebAuthnCredential, error) {
	if c.directory == nil || c.expected == nil {
		return chatgptwebauth.WebAuthnCredential{}, chatgptwebauth.ErrCredentialSuperseded
	}
	if errValidate := chatgptwebauth.ValidateWebAuthnCredential(&updated); errValidate != nil {
		return chatgptwebauth.WebAuthnCredential{}, errValidate
	}
	var mutationErr error
	installed, current, errMutate := c.directory.MutateRuntimeMetadataIfCurrent(c.writeContext(ctx), c.expected, func(candidate *cliproxyauth.Auth) {
		if mutationErr != nil || candidate == nil {
			return
		}
		credential, errParse := chatgptwebauth.ParseCredential(candidate.Metadata)
		if errParse != nil || credential.WebAuthn == nil ||
			!chatgptwebauth.WebAuthnAuthenticatorMatches(credential.WebAuthn, &updated) {
			mutationErr = chatgptwebauth.ErrCredentialSuperseded
			return
		}
		currentCount := credential.WebAuthn.SignCount
		if updated.SignCount < currentCount || updated.SignCount-currentCount > 1 {
			mutationErr = errors.New("chatgpt web Passkey signature counter is not monotonic")
			return
		}
		if chatgptwebauth.CompareWebAuthnLastUsedAt(updated.LastUsedAt, credential.WebAuthn.LastUsedAt) < 0 {
			mutationErr = errors.New("chatgpt web Passkey last-used timestamp moved backwards")
			return
		}
		webAuthn := updated
		webAuthn.Transports = append([]string(nil), updated.Transports...)
		credential.WebAuthn = &webAuthn
		credential.ApplyToMetadata(candidate.Metadata)
	})
	if errMutate != nil {
		return chatgptwebauth.WebAuthnCredential{}, errMutate
	}
	if !current || mutationErr != nil {
		if mutationErr != nil {
			return chatgptwebauth.WebAuthnCredential{}, mutationErr
		}
		return chatgptwebauth.WebAuthnCredential{}, chatgptwebauth.ErrCredentialSuperseded
	}
	persisted, errParse := chatgptwebauth.ParseCredential(installed.Metadata)
	if errParse != nil || persisted.WebAuthn == nil ||
		!chatgptwebauth.WebAuthnAuthenticatorMatches(persisted.WebAuthn, &updated) ||
		persisted.WebAuthn.SignCount != updated.SignCount {
		return chatgptwebauth.WebAuthnCredential{}, errors.New("persisted chatgpt web Passkey state is invalid")
	}
	result := *persisted.WebAuthn
	result.Transports = append([]string(nil), persisted.WebAuthn.Transports...)
	return result, nil
}

func (c webReloginCommit) persistAdvancedAccountSecurity(
	ctx context.Context,
	updated chatgptwebauth.AdvancedAccountSecurityCredential,
) (chatgptwebauth.AdvancedAccountSecurityCredential, error) {
	if c.directory == nil || c.expected == nil {
		return chatgptwebauth.AdvancedAccountSecurityCredential{}, chatgptwebauth.ErrCredentialSuperseded
	}
	if errValidate := chatgptwebauth.ValidateAdvancedAccountSecurityCredential(&updated); errValidate != nil {
		return chatgptwebauth.AdvancedAccountSecurityCredential{}, errValidate
	}
	var mutationErr error
	installed, current, errMutate := c.directory.MutateRuntimeMetadataIfCurrent(c.writeContext(ctx), c.expected, func(candidate *cliproxyauth.Auth) {
		if mutationErr != nil || candidate == nil {
			return
		}
		credential, errParse := chatgptwebauth.ParseCredential(candidate.Metadata)
		if errParse != nil || credential.AdvancedAccountSecurity == nil ||
			!chatgptwebauth.AdvancedAccountSecurityMaterialMatches(credential.AdvancedAccountSecurity, &updated) {
			mutationErr = chatgptwebauth.ErrCredentialSuperseded
			return
		}

		var incremented uint64
		for index := range updated.Passkeys {
			currentKey := &credential.AdvancedAccountSecurity.Passkeys[index].Credential
			updatedKey := &updated.Passkeys[index].Credential
			if updatedKey.SignCount < currentKey.SignCount || updatedKey.SignCount-currentKey.SignCount > 1 {
				mutationErr = errors.New("chatgpt web advanced security Passkey signature counter is not monotonic")
				return
			}
			incremented += uint64(updatedKey.SignCount - currentKey.SignCount)
			if chatgptwebauth.CompareWebAuthnLastUsedAt(updatedKey.LastUsedAt, currentKey.LastUsedAt) < 0 {
				mutationErr = errors.New("chatgpt web advanced security Passkey last-used timestamp moved backwards")
				return
			}
		}
		if incremented > 1 {
			mutationErr = errors.New("chatgpt web advanced security updated multiple Passkey counters")
			return
		}

		credential.AdvancedAccountSecurity = chatgptwebauth.CloneAdvancedAccountSecurityCredential(&updated)
		credential.ApplyToMetadata(candidate.Metadata)
	})
	if errMutate != nil {
		return chatgptwebauth.AdvancedAccountSecurityCredential{}, errMutate
	}
	if !current || mutationErr != nil {
		if mutationErr != nil {
			return chatgptwebauth.AdvancedAccountSecurityCredential{}, mutationErr
		}
		return chatgptwebauth.AdvancedAccountSecurityCredential{}, chatgptwebauth.ErrCredentialSuperseded
	}
	persisted, errParse := chatgptwebauth.ParseCredential(installed.Metadata)
	if errParse != nil || persisted.AdvancedAccountSecurity == nil ||
		!chatgptwebauth.AdvancedAccountSecurityMaterialMatches(persisted.AdvancedAccountSecurity, &updated) {
		return chatgptwebauth.AdvancedAccountSecurityCredential{}, errors.New("persisted chatgpt web advanced security state is invalid")
	}
	for index := range updated.Passkeys {
		persistedKey := &persisted.AdvancedAccountSecurity.Passkeys[index].Credential
		updatedKey := &updated.Passkeys[index].Credential
		if persistedKey.SignCount != updatedKey.SignCount || persistedKey.LastUsedAt != updatedKey.LastUsedAt {
			return chatgptwebauth.AdvancedAccountSecurityCredential{}, errors.New("persisted chatgpt web advanced security authenticator state is invalid")
		}
	}
	return *chatgptwebauth.CloneAdvancedAccountSecurityCredential(persisted.AdvancedAccountSecurity), nil
}
