package main

import "testing"

func TestWebLoginOwnership(t *testing.T) {
	for _, tc := range []struct {
		name, file, source string
		want               int
	}{
		{"coordinator cycle", "login.go", "type loginCoordinator struct{ service *Service }", 1},
		{"compatibility alias", "mail.go", "type api798MailboxSession struct{ service *LoginService }", 1},
		{"broad client settings", "login.go", "type Service struct{ settings Options }", 1},
		{"credential parameter", "auth.go", "func (*authorizationFlow) login(c *Credential){}", 1},
		{"writable state", "auth.go", "type verificationClient struct{ account *credentialLifecycle }", 1},
		{"indirect input", "auth.go", "type api798Mailbox struct{ open func(*LoginInput) }", 1},
		{"scoped request", "login.go", "var current *loginRun", 1},
		{"attempt values", "auth.go", "type passkeyProtocol struct{authURL string}", 0},
		{"policy imports web", "loginflow/policy.go", "import _ \"" + modulePrefix + webAuthPackage + "\"", 1},
		{"policy imports HTTP", "loginflow/policy.go", "import \"net/http\"", 1},
		{"policy values", "loginflow/policy.go", "import \"time\"", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var report report
			if err := report.scan(webAuthPackage+"/"+tc.file, []byte("package sample\n"+tc.source)); err != nil {
				t.Fatal(err)
			}
			if len(report.findings) != tc.want {
				t.Fatalf("got %v, want %d findings", report.findings, tc.want)
			}
		})
	}
}
