package main

import (
	"go/ast"
	"go/token"
	"strconv"
	"strings"
)

const webAuthPackage = "internal/auth/chatgptweb"

// Protocol steps only receive the data needed by their current operation.
// The coordinator owns method dispatch and the mutable account copy.
var webLoginProtocols = []string{
	"oauthProtocol", "authorizationFlow", "loginAuthorization", "verificationClient",
	"passkeyProtocol", "refreshTokenClient", "sessionTokenClient", "api798Mailbox", "api798MailboxSession",
	"loginSessionSource", "loginSession", "sentinelTransport",
}

var webLoginComponents = append([]string{
	"loginCoordinator", "loginRun", "loginBrowser", "browserRegionFlow",
	"oauthLogin", "passkeyLogin", "credentialRefresh", "credentialLifecycle",
}, webLoginProtocols...)

func checkLoginBoundaries(dir string, f *ast.File, add func(string, token.Pos)) {
	switch dir {
	case webAuthPackage + "/loginflow":
		for _, spec := range f.Imports {
			id, err := strconv.Unquote(spec.Path.Value)
			if err == nil && (strings.HasPrefix(id, modulePrefix) || id == "net" || strings.HasPrefix(id, "net/") || id == "github.com/bogdanfinn/fhttp") {
				add("keep login policy independent of accounts and network transports", spec.Pos())
			}
		}
	case webAuthPackage:
		rules := []ownershipRule{
			{"LoginService", webLoginComponents},
			{"Options", append([]string{"Service"}, webLoginComponents...)},
			{"LoginInput", webLoginProtocols},
			{"Credential", webLoginProtocols},
			{"credentialLifecycle", webLoginProtocols},
		}
		for _, decl := range f.Decls {
			for _, rule := range rules {
				rule.checkDeclaration(decl, add)
			}
		}
	}
}
