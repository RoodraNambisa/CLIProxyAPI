// Package main demonstrates how to use coreauth.Manager.HttpRequest/NewHttpRequest
// to execute arbitrary HTTP requests with provider credentials injected.
// It sends synthetic requests to a private loopback server.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	clipexec "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
)

const providerKey = "echo"

// EchoExecutor is a minimal provider implementation for demonstration purposes.
type EchoExecutor struct {
	endpoint string
	client   *http.Client
}

var _ coreauth.ProviderExecutor = EchoExecutor{}

func (EchoExecutor) Identifier() string { return providerKey }

func (e EchoExecutor) PrepareRequest(req *http.Request, a *coreauth.Auth) error {
	if req == nil || req.URL == nil || e.endpoint == "" || req.URL.String() != e.endpoint || (req.Host != "" && req.Host != req.URL.Host) {
		return errors.New("echo: unexpected destination")
	}
	if a == nil || a.Attributes["api_key"] == "" {
		return errors.New("echo: missing demo key")
	}
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	req.Header.Set("Authorization", "Bearer "+a.Attributes["api_key"])
	return nil
}

func (e EchoExecutor) HttpRequest(ctx context.Context, a *coreauth.Auth, req *http.Request) (*http.Response, error) {
	if req == nil || e.client == nil {
		return nil, errors.New("echo: missing request or client")
	}
	if ctx == nil {
		ctx = req.Context()
	}
	prepared := req.Clone(ctx)
	if err := e.PrepareRequest(prepared, a); err != nil {
		return nil, err
	}
	return e.client.Do(prepared)
}

func (EchoExecutor) Execute(context.Context, *coreauth.Auth, clipexec.Request, clipexec.Options) (clipexec.Response, error) {
	return clipexec.Response{}, errors.New("echo executor: Execute not implemented")
}

func (EchoExecutor) ExecuteStream(context.Context, *coreauth.Auth, clipexec.Request, clipexec.Options) (*clipexec.StreamResult, error) {
	return nil, errors.New("echo executor: ExecuteStream not implemented")
}

func (EchoExecutor) Refresh(context.Context, *coreauth.Auth) (*coreauth.Auth, error) {
	return nil, errors.New("echo executor: Refresh not implemented")
}

func (EchoExecutor) CountTokens(context.Context, *coreauth.Auth, clipexec.Request, clipexec.Options) (clipexec.Response, error) {
	return clipexec.Response{}, errors.New("echo executor: CountTokens not implemented")
}

// A local fixture verifies the header without sending credentials to an
// external echo service or returning them in the response.
func run(ctx context.Context, out io.Writer) error {
	const demoKey = "demo-api-key"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+demoKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client := server.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	manager := coreauth.NewManagerWithIsolatedModels(nil, nil, nil)
	defer manager.StopAutoRefresh()
	manager.RegisterExecutor(EchoExecutor{endpoint: server.URL, client: client})
	auth := &coreauth.Auth{ID: "demo-echo", Provider: providerKey, Attributes: map[string]string{"api_key": demoKey}}

	// Prepare a request for execution with the caller's HTTP client.
	prepared, err := manager.NewHttpRequest(ctx, auth, http.MethodGet, server.URL, nil, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(prepared)
	if err != nil {
		return err
	}
	if err = report(out, prepared.Method, resp); err != nil {
		return err
	}

	// Let the manager delegate preparation and execution to EchoExecutor.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, strings.NewReader("{}"))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err = manager.HttpRequest(ctx, auth, req)
	if err != nil {
		return err
	}
	return report(out, req.Method, resp)
}

func report(out io.Writer, method string, resp *http.Response) error {
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("%s: unexpected status %d", method, resp.StatusCode)
	}
	_, err := fmt.Fprintf(out, "%s %d\n", method, resp.StatusCode)
	return err
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := run(ctx, os.Stdout); err != nil {
		panic(err)
	}
}
