// Package main demonstrates how to create a custom AI provider executor
// and integrate it with the CLI Proxy API server. This example shows how to:
// - Create a custom executor that implements the Executor interface
// - Register custom translators for request/response transformation
// - Integrate the custom provider with the SDK server
// - Register custom models in the model registry
//
// Configure an explicit endpoint for the non-streaming upstream.
package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/api"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v6/sdk/auth"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	clipexec "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	sdktr "github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
)

const (
	// providerKey is the identifier for our custom provider.
	providerKey = "myprov"

	// fOpenAI represents the OpenAI chat format.
	fOpenAI = sdktr.FormatOpenAI

	// fMyProv represents our custom provider's chat format.
	fMyProv = sdktr.Format(providerKey)
)

// init registers trivial translators for demonstration purposes.
// In a real implementation, you would implement proper request/response
// transformation logic between OpenAI format and your provider's format.
func init() {
	sdktr.Register(fOpenAI, fMyProv,
		func(model string, raw []byte, stream bool) []byte { return raw },
		sdktr.ResponseTransform{
			Stream: func(ctx context.Context, model string, originalReq, translatedReq, raw []byte, param *any) [][]byte {
				return [][]byte{raw}
			},
			NonStream: func(ctx context.Context, model string, originalReq, translatedReq, raw []byte, param *any) []byte {
				return raw
			},
		},
	)
}

// MyExecutor is a minimal provider implementation for demonstration purposes.
// It implements the Executor interface to handle requests to a custom AI provider.
type MyExecutor struct{}

var _ coreauth.ProviderExecutor = MyExecutor{}

// Identifier returns the unique identifier for this executor.
func (MyExecutor) Identifier() string { return providerKey }

// PrepareRequest only attaches credentials to the configured destination.
// Do not trust a request URL supplied independently of the credential.
func (MyExecutor) PrepareRequest(req *http.Request, a *coreauth.Auth) error {
	if req == nil || req.URL == nil || a == nil {
		return errors.New("myprov: missing request or credential")
	}
	target := req.URL
	loopback := target.Scheme == "http" && net.ParseIP(target.Hostname()).IsLoopback()
	if target.Hostname() == "" || (target.Scheme != "https" && !loopback) || target.User != nil ||
		target.Fragment != "" || target.Opaque != "" || (req.Host != "" && req.Host != target.Host) ||
		target.String() != setting(a, "endpoint") {
		return errors.New("myprov: expected the configured HTTPS endpoint or a loopback address")
	}
	if key := setting(a, "api_key"); key != "" {
		if req.Header == nil {
			req.Header = make(http.Header)
		}
		req.Header.Set("Authorization", "Bearer "+key)
	}
	return nil
}

// SDK callers can supply attributes. File-backed records keep custom fields in Metadata.
func setting(a *coreauth.Auth, name string) string {
	if a == nil {
		return ""
	}
	v, ok := a.Attributes[name]
	if !ok {
		v, _ = a.Metadata[name].(string)
	}
	return strings.TrimSpace(v)
}

func (e MyExecutor) HttpRequest(ctx context.Context, a *coreauth.Auth, req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, errors.New("myprov: missing request")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	// WithContext would share the caller's header map.
	return e.send(a, req.Clone(ctx))
}

func (e MyExecutor) send(a *coreauth.Auth, req *http.Request) (*http.Response, error) {
	if err := e.PrepareRequest(req, a); err != nil {
		return nil, err
	}
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	transport, _, err := proxyutil.BuildHTTPTransport(a.ProxyURL)
	if err != nil {
		return nil, errors.New("myprov: invalid proxy configuration")
	}
	if transport != nil {
		// This short example does not maintain a per-credential connection pool.
		transport.DisableKeepAlives = true
		client.Transport = transport
	}
	resp, err := client.Do(req)
	if err != nil {
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		// The transport error may include a URL with sensitive parameters.
		return nil, errors.New("myprov: upstream connection failed")
	}
	return resp, nil
}

func (e MyExecutor) Execute(ctx context.Context, a *coreauth.Auth, req clipexec.Request, _ clipexec.Options) (clipexec.Response, error) {
	target := setting(a, "endpoint")
	if target == "" {
		return clipexec.Response{}, errors.New("myprov: configure an endpoint before sending requests")
	}
	upstream, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(req.Payload))
	if err != nil {
		return clipexec.Response{}, errors.New("myprov: invalid endpoint")
	}
	upstream.Header.Set("Content-Type", "application/json")
	resp, err := e.send(a, upstream)
	if err != nil {
		return clipexec.Response{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return clipexec.Response{}, &coreauth.Error{HTTPStatus: resp.StatusCode, Message: "myprov: upstream request failed"}
	}
	const maxReply = 8 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxReply+1))
	if err != nil {
		return clipexec.Response{}, err
	}
	if len(body) > maxReply {
		return clipexec.Response{}, errors.New("myprov: response exceeds the example's 8 MiB limit")
	}
	return clipexec.Response{Payload: body}, nil
}

func (MyExecutor) CountTokens(context.Context, *coreauth.Auth, clipexec.Request, clipexec.Options) (clipexec.Response, error) {
	return clipexec.Response{}, errors.New("count tokens not implemented")
}

func (MyExecutor) ExecuteStream(context.Context, *coreauth.Auth, clipexec.Request, clipexec.Options) (*clipexec.StreamResult, error) {
	return nil, errors.New("myprov: streaming is unavailable in this example")
}

func (MyExecutor) Refresh(ctx context.Context, a *coreauth.Auth) (*coreauth.Auth, error) {
	return a, nil
}

func main() {
	cfg, err := config.LoadConfig("config.yaml")
	if err != nil {
		panic(err)
	}

	tokenStore := sdkAuth.NewFileTokenStore()
	tokenStore.SetBaseDir(cfg.AuthDir)
	core := coreauth.NewManagerWithIsolatedModels(tokenStore, nil, nil)
	core.RegisterExecutor(MyExecutor{})

	models := []*cliproxy.ModelInfo{{ID: "myprov-pro-1", Object: "model", Type: providerKey, DisplayName: "MyProv Pro 1"}}
	svc, err := cliproxy.NewIsolatedBuilder().
		WithConfig(cfg).
		WithConfigPath("config.yaml").
		WithCoreAuthManager(core).
		WithServerOptions(
			// Keep the service's configured request logging policy.
			api.WithMiddleware(func(c *gin.Context) { c.Header("X-Example", "custom-provider"); c.Next() }),
		).
		WithCustomProviderModels(providerKey, models).
		Build()
	if err != nil {
		panic(err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	if errRun := svc.Run(ctx); errRun != nil && !errors.Is(errRun, context.Canceled) {
		panic(errRun)
	}
}
