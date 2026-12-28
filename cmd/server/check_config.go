package main

import (
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
)

var yamlLine = regexp.MustCompile(`(?:^|\s)line ([0-9]{1,9}):`)

// checkLocalConfig deliberately runs before .env, remote stores, OAuth,
// admin-key persistence, the management UI, workers and listeners. Diagnostics
// use constant field names, never URLs, YAML excerpts or error strings.
func checkLocalConfig(path string, out, errs io.Writer) int {
	fail := func(msg string) int { fmt.Fprintln(errs, "Configuration invalid:", msg); return 1 }
	data, err := config.ReadConfigFile(path)
	if err != nil {
		return fail("cannot read local configuration file")
	}
	cfg, err := config.ParseConfigBytes(data)
	if err != nil {
		if m := yamlLine.FindStringSubmatch(err.Error()); len(m) > 0 {
			return fail("check YAML at line " + m[1])
		}
		return fail("check YAML types and configuration policies")
	}
	if cfg.Port < 0 || cfg.Port > 65535 {
		return fail("port must be in 0..65535")
	}
	if h := cfg.Host; strings.ContainsAny(h, " \t\n\r/?#@") || strings.Contains(h, ":") && net.ParseIP(h) == nil {
		return fail("host must be a host name or unbracketed IP address")
	}
	if cfg.TLS.Enable {
		if !checkTLSFiles(cfg.TLS.Cert, cfg.TLS.Key) {
			return fail("tls.cert and tls.key must be a readable certificate and matching private key")
		}
	}
	if field := checkNetworkConfig(cfg); field != "" {
		return fail("check " + field)
	}
	if cfg.Port == 0 {
		fmt.Fprintln(errs, "Warning: port 0 requests an ephemeral listener")
	}
	fmt.Fprintln(out, "Configuration valid (local checks only)")
	return 0
}

func checkTLSFiles(cert, key string) bool {
	for _, path := range []string{cert, key} {
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() > 16<<20 {
			return false
		}
	}
	_, err := tls.LoadX509KeyPair(cert, key)
	return err == nil
}

func checkNetworkConfig(cfg *config.Config) string {
	if _, err := proxyutil.Parse(cfg.ProxyURL); err != nil {
		return "proxy-url"
	}
	if _, ok := config.NormalizeRoutingStrategy(cfg.Routing.Strategy); !ok {
		return "routing.strategy"
	}
	for _, k := range cfg.CodexKey {
		if !validProviderURL(k.BaseURL, k.ProxyURL) {
			return "codex-api-key base-url or proxy-url"
		}
	}
	for _, k := range cfg.ClaudeKey {
		if !validProviderURL(k.BaseURL, k.ProxyURL) {
			return "claude-api-key base-url or proxy-url"
		}
	}
	for _, k := range cfg.GeminiKey {
		if !validProviderURL(k.BaseURL, k.ProxyURL) {
			return "gemini-api-key base-url or proxy-url"
		}
	}
	for _, k := range cfg.VertexCompatAPIKey {
		if !validProviderURL(k.BaseURL, k.ProxyURL) {
			return "vertex-api-key base-url or proxy-url"
		}
	}
	for _, group := range cfg.OpenAICompatibility {
		if !validProviderURL(group.BaseURL, "") {
			return "openai-compatibility base-url"
		}
		for _, k := range group.APIKeyEntries {
			if !validProviderURL("", k.ProxyURL) {
				return "openai-compatibility proxy-url"
			}
		}
	}
	return ""
}

func validProviderURL(base, proxy string) bool {
	if _, err := proxyutil.Parse(proxy); err != nil {
		return false
	}
	if base == "" {
		return true
	}
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") || u.Fragment != "" {
		return false
	}
	if p := u.Port(); p != "" {
		n, err := strconv.ParseUint(p, 10, 16)
		return err == nil && n > 0
	}
	return !strings.HasSuffix(u.Host, ":")
}
