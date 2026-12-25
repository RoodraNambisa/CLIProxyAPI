package executor

import (
	"context"
	"time"

	chatgptwebauth "github.com/router-for-me/CLIProxyAPI/v6/internal/auth/chatgptweb"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

// The scheduler reads credential identities and binds an operation to the
// current store. Only the acquisition implementation may mutate credentials.
type accountInfoDirectory interface {
	GetByID(string) (*cliproxyauth.Auth, bool)
	ChatGPTWebAuths() []*cliproxyauth.Auth
	CredentialStoreLifetime() (context.Context, uint64)
	WithCredentialStoreRevision(context.Context, uint64) context.Context
}

type accountInfoSource interface {
	cachedChatGPTWebAccountInfoOutcomeForInstance(string, string) (chatGPTWebAccountInfoOutcome, bool)
	refreshChatGPTWebAccountInfoForInstance(context.Context, string, string, bool) chatGPTWebAccountInfoOutcome
	acquisitionTimeout() time.Duration
}

type accountInfoAccess struct {
	directory accountInfoDirectory
	source    accountInfoSource
}

func (e *ChatGPTWebExecutor) accountInfoAccess() accountInfoAccess {
	if e == nil {
		return accountInfoAccess{}
	}
	access := accountInfoAccess{source: e}
	if e.manager != nil {
		access.directory = e.manager
	}
	return access
}

func (e *ChatGPTWebExecutor) acquisitionTimeout() time.Duration { return e.accountInfoTimeout }

// A store change can preserve both the credential and its runtime instance.
// Join decisions use the retirement signal. The write condition also covers
// the interval between finishing I/O and entering the mutation barrier.
func (access accountInfoAccess) store() (context.Context, uint64) {
	if access.directory == nil {
		return context.Background(), 0
	}
	return access.directory.CredentialStoreLifetime()
}

func (access accountInfoAccess) acquisition(base, store context.Context, revision uint64) (context.Context, context.CancelFunc) {
	if access.directory != nil {
		base = access.directory.WithCredentialStoreRevision(base, revision)
	}
	timeout := chatgptwebauth.DefaultAcquisitionTimeout
	if access.source != nil {
		if configured := access.source.acquisitionTimeout(); configured > 0 {
			timeout = configured
		}
	}
	ctx, cancel := newChatGPTWebAccountInfoCallContext(base, timeout)
	if store.Done() == nil {
		return ctx, cancel
	}
	stop := context.AfterFunc(store, cancel)
	if store.Err() != nil {
		cancel()
	}
	return ctx, func() {
		stop()
		cancel()
	}
}
