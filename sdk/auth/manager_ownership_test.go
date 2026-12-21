package auth

import (
	"context"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type loginFixture func()

func (loginFixture) Provider() string            { return "test" }
func (loginFixture) RefreshLead() *time.Duration { return nil }
func (login loginFixture) Login(context.Context, *config.Config, *LoginOptions) (*coreauth.Auth, error) {
	login()
	return &coreauth.Auth{ID: "fixture.json", FileName: "fixture.json", Provider: "test", Metadata: map[string]any{"type": "test"}}, nil
}

func TestLoginCannotWriteToNewStoreAfterInteractiveStep(t *testing.T) {
	first, second := NewFileTokenStore(), NewFileTokenStore()
	m := NewManager(first)
	m.Register(loginFixture(func() { m.SetStore(second) }))
	_, _, err := m.Login(t.Context(), "test", &config.Config{AuthDir: t.TempDir()}, nil)
	if err == nil {
		t.Fatal("interactive login wrote through a replacement store")
	}
}
