package main

import (
	"context"
	"errors"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	"net/http"
	"strings"
	"testing"
)

func TestExampleRunsLocallyWithoutPrintingCredentials(t *testing.T) {
	var out strings.Builder
	if err := run(t.Context(), &out); err != nil {
		t.Fatal(err)
	}
	if out.String() != "GET 204\nPOST 204\n" {
		t.Fatal("unexpected demo output")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, &out); !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected cancellation: %v", err)
	}
}
func TestEchoRejectsOtherDestinations(t *testing.T) {
	executor := EchoExecutor{endpoint: "http://127.0.0.1:8000"}
	req, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:8001", nil)
	if err := executor.PrepareRequest(req, &coreauth.Auth{Attributes: map[string]string{"api_key": "example"}}); err == nil || req.Header.Get("Authorization") != "" {
		t.Fatal("credential accepted for a different server")
	}
}
