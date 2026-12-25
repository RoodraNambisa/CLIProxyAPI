package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

func sampleAuth() *coreauth.Auth {
	return &coreauth.Auth{Metadata: map[string]any{"access_token": "example", "project_id": " quoted \"project\" "}}
}

func TestExportTriesNextSourceAndSortsModels(t *testing.T) {
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != antigravityModelsPath {
			t.Error("followed a redirect")
		}
		http.Redirect(w, r, "/private", http.StatusTemporaryRedirect)
	}))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]string
		if r.URL.Path != antigravityModelsPath || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer example" ||
			json.NewDecoder(r.Body).Decode(&payload) != nil || payload["project"] != "quoted \"project\"" {
			t.Error("unexpected model request")
		}
		_, _ = io.WriteString(w, `{"models":{"z":{"maxTokens":256,"maxOutputTokens":50},"tab_jump_flash_lite_preview":{},"a":{"displayName":"Visible"}}}`)
	}))
	defer second.Close()
	dst := filepath.Join(t.TempDir(), "models.json")
	for _, pretty := range []bool{false, true} {
		n, err := exportModels(t.Context(), sampleAuth(), []string{first.URL, second.URL}, dst, pretty)
		if err != nil || n != 2 {
			t.Fatalf("export: %d, %v", n, err)
		}
		raw, err := os.ReadFile(dst)
		var out modelOutput
		if err != nil || json.Unmarshal(raw, &out) != nil || len(out.Models) != 2 || strings.Contains(string(raw), "\n") != pretty {
			t.Fatal("invalid output format")
		}
		a, z := out.Models[0], out.Models[1]
		if a.ID != "a" || a.DisplayName != "Visible" || z.ID != "z" || z.DisplayName != "z" || z.ContextLength != 256 || z.MaxCompletionTokens != 50 {
			t.Fatal("unexpected model fields")
		}
	}
}

func TestExportFailuresKeepExistingData(t *testing.T) {
	dir := t.TempDir()
	dst := filepath.Join(dir, "models.json")
	const original = "previous catalog"
	if err := os.WriteFile(dst, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"unavailable", 503, "private upstream detail"},
		{"truncated", 200, `{"models":{"looks-valid":{}}`},
		{"missing", 200, "{}"},
		{"empty", 200, `{"models":{}}`},
		{"invalid", 200, `{"models":{"bad":null}}`},
		{"ambiguous", 200, `{"models":{" a":{},"a ":{}}}`},
		{"filtered", 200, `{"models":{"chat_20706":{}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			n, err := exportModels(t.Context(), sampleAuth(), []string{srv.URL}, dst, false)
			if err == nil || n != 0 || strings.Contains(err.Error(), tc.body) {
				t.Fatal("failed export leaked data or reported success")
			}
			if got, err := os.ReadFile(dst); err != nil || string(got) != original {
				t.Fatal("overwrote prior export")
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := installCatalog(ctx, dst, []byte("partial")); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled export installed")
	}
	if err := installCatalog(t.Context(), dir, []byte("invalid")); err == nil {
		t.Fatal("replaced non-regular output")
	}
	if err := installCatalog(t.Context(), filepath.Join(dir, "missing", "models"), []byte("data")); err == nil {
		t.Fatal("ignored staging error")
	}
	if got, err := os.ReadFile(dst); err != nil || string(got) != original {
		t.Fatal("lost prior export")
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Fatal("leaked staging files")
	}
}

func TestNoRequestWithInvalidProxyOrCanceledContext(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer srv.Close()
	sources := []string{srv.URL}
	auth := sampleAuth()
	auth.ProxyURL = "invalid"
	if _, err := fetchModels(t.Context(), auth, sources); err == nil {
		t.Fatal("ignored invalid proxy")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := fetchModels(ctx, sampleAuth(), sources); !errors.Is(err, context.Canceled) {
		t.Fatal("lost cancellation")
	}
	if calls.Load() != 0 {
		t.Fatal("unexpected upstream call")
	}
}
