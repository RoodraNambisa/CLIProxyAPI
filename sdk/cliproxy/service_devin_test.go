package cliproxy

import (
	"bytes"
	"context"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/runtime/executor/helps"
	_ "github.com/router-for-me/CLIProxyAPI/v6/internal/translator"
	coreauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
	x "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/translator"
	"google.golang.org/protobuf/encoding/protowire"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDevinServiceDispatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Basic fixture-fixture" || r.URL.Path != helps.DevinChatPath {
			t.Error("bad request target or auth")
		}
		_, payload, err := helps.ReadConnectFrame(r.Body)
		if err != nil || !bytes.Contains(payload, []byte("swe-1-6-slow")) || !bytes.Contains(payload, []byte("ping")) {
			t.Errorf("malformed request: %v", err)
		}
		frame := protowire.AppendString(protowire.AppendTag(nil, 3, protowire.BytesType), "pong")
		detail := protowire.AppendVarint(protowire.AppendTag(nil, 2, protowire.VarintType), 10)
		detail = protowire.AppendVarint(protowire.AppendTag(detail, 3, protowire.VarintType), 2)
		frame = protowire.AppendBytes(protowire.AppendTag(frame, 7, protowire.BytesType), detail)
		w.Header().Set("Content-Type", "application/connect+proto")
		_, _ = w.Write(helps.WrapConnectEnvelope(frame))
		_, _ = w.Write(helps.WrapConnectEnvelopeWithFlag(helps.ConnectFlagEndStream, []byte("{}")))
	}))
	defer server.Close()
	cfg := &config.Config{OAuthModelAlias: map[string][]config.OAuthModelAlias{"devin": {{Name: "devin/swe-1-6-slow", Alias: "devin-test-slow", Fork: true}}}}
	m := coreauth.NewManager(nil, nil, nil)
	m.SetConfig(cfg)
	m.SetOAuthModelAlias(cfg.OAuthModelAlias)
	s := &Service{coreManager: m, cfg: cfg}
	a, err := m.Register(t.Context(), &coreauth.Auth{ID: "devin-test", Provider: "devin", Status: coreauth.StatusActive, Metadata: map[string]any{"base_url": server.URL, "session_token": "fixture"}})
	if err != nil || !s.refreshModelRegistrationForAuth(a) {
		t.Fatalf("register: %v", err)
	}
	defer GlobalModelRegistry().UnregisterClient(a.ID)
	if GlobalModelRegistry().ClientSupportsModel(a.ID, "swe-1-6-slow") {
		t.Fatal("bare ID leaked")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, test := range []struct {
		format translator.Format
		body   string
	}{
		{translator.FormatOpenAI, `{"messages":[{"role":"user","content":"ping"}]}`},
		{translator.FormatOpenAIResponse, `{"input":"ping"}`},
		{translator.FormatClaude, `{"messages":[{"role":"user","content":"ping"}]}`},
	} {
		req := x.Request{Model: "devin-test-slow", Payload: []byte(test.body)}
		opts := x.Options{SourceFormat: test.format, OriginalRequest: req.Payload}
		resp, err := m.Execute(ctx, []string{"devin"}, req, opts)
		if err != nil || !strings.Contains(string(resp.Payload), "pong") || !strings.Contains(string(resp.Payload), "10") {
			t.Fatalf("%s: %v %s", test.format, err, resp.Payload)
		}
		opts.Stream = true
		stream, errStream := m.ExecuteStream(ctx, []string{"devin"}, req, opts)
		if errStream != nil {
			t.Fatal(errStream)
		}
		var out bytes.Buffer
		for chunk := range stream.Chunks {
			if chunk.Err != nil && chunk.Err != io.EOF {
				t.Fatal(chunk.Err)
			}
			out.Write(chunk.Payload)
		}
		if !strings.Contains(out.String(), "pong") {
			t.Fatalf("%s: %s", test.format, out.String())
		}
	}
}

func TestDevinAccountQuotaOnlyForExplicitLimits(t *testing.T) {
	for _, message := range []string{"weekly usage quota exhausted", "temporary overload"} {
		m := coreauth.NewManager(nil, nil, nil)
		a, err := m.Register(t.Context(), &coreauth.Auth{ID: "test-devin-limit", Provider: "devin", Status: coreauth.StatusActive})
		if err != nil {
			t.Fatal(err)
		}
		delay := time.Hour
		m.MarkResult(t.Context(), coreauth.Result{AuthID: a.ID, Provider: "devin", Model: "devin/model", RetryAfter: &delay, Error: &coreauth.Error{HTTPStatus: 429, Message: message}})
		updated, _ := m.GetByID(a.ID)
		if (updated.CooldownScope == "auth") != strings.HasPrefix(message, "weekly") {
			t.Fatalf("%s: %s", message, updated.CooldownScope)
		}
	}
}
