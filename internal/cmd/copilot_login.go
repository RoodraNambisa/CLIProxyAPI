package cmd

import (
	"context"
	"fmt"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/copilot"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	sdkauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	log "github.com/sirupsen/logrus"
)

func DoCopilotLogin(cfg *config.Config, opts *LoginOptions) {
	if opts == nil {
		opts = &LoginOptions{}
	}
	_, path, err := newAuthManager().Login(context.Background(), copilot.Provider, cfg, &sdkauth.LoginOptions{NoBrowser: opts.NoBrowser})
	if err != nil {
		log.Error("Copilot authentication failed")
		return
	}
	if path != "" {
		fmt.Printf("Authentication saved to %s\n", path)
	}
	fmt.Println("Copilot authentication successful!")
}
